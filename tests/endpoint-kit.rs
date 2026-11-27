// Copyright (c) 2026, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).

//! Runs the `endpoint-kit` cases against `de serve` three ways: by calling
//! `de::serve::SparqlService` directly, against the `de` binary over a
//! socket, and against `de::serve::axum`'s server, in this process, over a
//! socket. The services built in this process also take the Graph Store
//! Protocol, through a writer that keeps each graph in an HDT file of its
//! own, as a server built on `de` can; the binary's run checks that
//! `de serve` keeps answering 501 on `/store`.
//!
//! The cases live in the `endpoint-kit` workspace crate so that servers built
//! on `de` can run them too. This file loads the kit's fixture graphs into
//! HDT files, one per graph with its IRI in the header, and lists the cases
//! `de` fails today. Each entry names the fix that should remove it; the
//! report is written to `target/endpoint-kit-*.txt`.
//!
//! The suite is a single test so that nothing else runs while the memory and
//! CPU-time contracts measure this process.

#![cfg(feature = "server")]

use de::serve::{
    DatasetSelection, DatasetSource, EvalOptions, GraphStoreWrite, HdtDirectory, HttpError,
    RequestBody, ServerConfig, ServiceOptions, SparqlService, StoreGraph, Triples, Written, Yasgui,
    axum::AxumServer,
};
use endpoint_kit::{
    Capabilities, FixtureSet, HttpTarget, InProcess, KitResponse, PeakAlloc, Report, ServerProcess,
    ServiceSettings, SpawnedServer, Suite, Target,
};
use http::{HeaderValue, StatusCode, header::ALLOW};
use oxrdf::{NamedNode, Triple};
use spareval::QueryResults;
use spargebra::SparqlParser;
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[global_allocator]
static ALLOCATOR: PeakAlloc = PeakAlloc::new();

/// Every run turns CORS on, so that the CORS cases check `--cors`.
fn suite(
    label: &str,
    graph_store: bool,
    expected_failures: &[(&'static str, &'static str)],
) -> Suite {
    let capabilities = Capabilities {
        cors: true,
        graph_store,
        ..Capabilities::default()
    };
    expected_failures.iter().fold(
        Suite::new(label).capabilities(capabilities),
        |suite, (id, reason)| suite.expect_failure(id, reason),
    )
}

/// Builds one HDT per fixture graph in `<fixtures>/store`, with the graph's
/// IRI in its header so that `de` serves it under that IRI.
fn build_store(fixtures: &FixtureSet) -> anyhow::Result<PathBuf> {
    let store = fixtures.dir.join("store");
    std::fs::create_dir_all(&store)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    for graph in &fixtures.graphs {
        let hdt = store.join(format!("{}.hdt", graph.name));
        runtime.block_on(de::create::do_create_with_options(
            Some(&hdt.to_string_lossy()),
            &[graph.ntriples.to_string_lossy().into_owned()],
            false,
            Some(&graph.iri),
            &[],
            None,
            None,
        ))?;
    }
    Ok(store)
}

/// `de serve`'s service, with its query page, over the fixtures, and with
/// the Graph Store Protocol written through an [`HdtWriter`].
fn service(fixtures: &FixtureSet, settings: &ServiceSettings) -> anyhow::Result<SparqlService> {
    let mut options = ServiceOptions::default();
    options.cors = true;
    options.query_timeout = settings.query_timeout;
    let location = build_store(fixtures)?;
    let dir = Arc::new(HdtDirectory::new(&location)?);
    Ok(SparqlService::new(Arc::clone(&dir))
        .with_options(options)
        .with_routes(Yasgui)
        .with_graph_store(HdtWriter { dir, location }))
}

/// Graph Store Protocol writes into the directory a service serves, each
/// graph an HDT file of its own, named after a hash of its IRI. `de serve`
/// has no writer; this one lets the kit's write cases check the service's
/// side of the protocol. Its default graph is the union of the others, so it
/// can't be written.
struct HdtWriter {
    dir: Arc<HdtDirectory>,
    location: PathBuf,
}

impl HdtWriter {
    fn named(graph: &StoreGraph) -> Result<&NamedNode, HttpError> {
        match graph {
            StoreGraph::Named(graph) => Ok(graph),
            StoreGraph::Default => Err(HttpError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "the default graph is the union of the named graphs: write to one of those",
            )
            .with_header(ALLOW, HeaderValue::from_static("GET, HEAD"))),
        }
    }

    /// The file `graph` is in now, if it exists.
    fn current_file(&self, graph: &NamedNode) -> Result<Option<PathBuf>, HttpError> {
        self.dir.refresh()?;
        self.dir
            .store()
            .graph_path(graph.as_str())
            .map_err(|e| failed("looking up the graph", &e))
    }

    /// The file this writer keeps `graph` in.
    fn file(&self, graph: &NamedNode) -> PathBuf {
        let mut hasher = DefaultHasher::new();
        graph.as_str().hash(&mut hasher);
        self.location.join(format!("{:016x}.hdt", hasher.finish()))
    }

    /// The graph's triples now.
    fn triples(&self, graph: &NamedNode) -> Result<Vec<Triple>, HttpError> {
        let mut selection = DatasetSelection::default();
        selection.named_graph_uris = vec![graph.as_str().to_owned()];
        let dataset = self.dir.open(&selection)?;
        let query = SparqlParser::new()
            .parse_query(&format!(
                "CONSTRUCT {{ ?s ?p ?o }} WHERE {{ GRAPH {graph} {{ ?s ?p ?o }} }}"
            ))
            .map_err(|e| failed("parsing the CONSTRUCT", &e))?;
        match dataset.evaluate(&query, &EvalOptions::default()) {
            Ok(QueryResults::Graph(triples)) => triples
                .collect::<Result<_, _>>()
                .map_err(|e| failed("reading the graph", &e)),
            Ok(_) => Err(failed("reading the graph", &"CONSTRUCT gave no graph")),
            Err(e) => Err(failed("reading the graph", &e)),
        }
    }

    /// Makes `triples` the whole of `graph`, replacing the file it was in.
    fn write(&self, graph: &NamedNode, triples: &[Triple]) -> Result<Written, HttpError> {
        let old = self.current_file(graph)?;
        let mut nt = tempfile::Builder::new()
            .suffix(".nt")
            .tempfile()
            .map_err(|e| failed("staging the graph", &e))?;
        for triple in triples {
            writeln!(nt, "{triple} .").map_err(|e| failed("staging the graph", &e))?;
        }
        nt.flush().map_err(|e| failed("staging the graph", &e))?;
        let mut hdt =
            hdt::Hdt::read_nt(nt.path()).map_err(|e| failed("building the graph's HDT", &e))?;
        de::hdt_meta::set_graph_iri_metadata_in_hdt(&mut hdt, graph.as_str())
            .map_err(|e| failed("naming the graph's HDT", &e))?;
        let file = self.file(graph);
        de::create::write_hdt_to_path(&hdt, &file)
            .map_err(|e| failed("writing the graph's HDT", &e))?;
        match old {
            Some(old) if old != file => {
                std::fs::remove_file(&old)
                    .map_err(|e| failed("removing the graph's old file", &e))?;
                Ok(Written::Existed)
            }
            Some(_) => Ok(Written::Existed),
            None => Ok(Written::Created),
        }
    }
}

impl GraphStoreWrite for HdtWriter {
    fn replace(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError> {
        let graph = Self::named(graph)?;
        let triples = triples.collect::<Result<Vec<_>, _>>()?;
        self.write(graph, &triples)
    }

    fn merge(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError> {
        let graph = Self::named(graph)?;
        let added = triples.collect::<Result<Vec<_>, _>>()?;
        let mut all = if self.current_file(graph)?.is_some() {
            self.triples(graph)?
        } else {
            Vec::new()
        };
        let mut seen: HashSet<Triple> = all.iter().cloned().collect();
        all.extend(
            added
                .into_iter()
                .filter(|triple| seen.insert(triple.clone())),
        );
        self.write(graph, &all)
    }

    fn delete(&self, graph: &StoreGraph) -> Result<bool, HttpError> {
        let graph = Self::named(graph)?;
        let Some(file) = self.current_file(graph)? else {
            return Ok(false);
        };
        std::fs::remove_file(&file).map_err(|e| failed("removing the graph's file", &e))?;
        Ok(true)
    }
}

fn failed(what: &str, error: &dyn std::fmt::Display) -> HttpError {
    HttpError::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("{what}: {error}"),
    )
}

fn in_process(
    fixtures: &FixtureSet,
    settings: &ServiceSettings,
) -> anyhow::Result<Box<dyn Target>> {
    let service = service(fixtures, settings)?;
    Ok(Box::new(InProcess::new(
        move |request: http::Request<Vec<u8>>| {
            let mut request = request.map(RequestBody::from);
            let (parts, body) = service.handle(&mut request).into_parts();
            Ok(KitResponse {
                status: parts.status,
                headers: parts.headers,
                body: body.into_reader(),
            })
        },
    )))
}

fn spawned(fixtures: &FixtureSet, settings: &ServiceSettings) -> anyhow::Result<Box<dyn Target>> {
    let store_dir = build_store(fixtures)?;
    let port = endpoint_kit::free_port()?;
    let bind = format!("127.0.0.1:{port}");
    let mut command = Command::new(env!("CARGO_BIN_EXE_de"));
    command
        .arg("serve")
        .arg("--location")
        .arg(&store_dir)
        .arg("--bind")
        .arg(&bind)
        .arg("--cors");
    if let Some(timeout) = settings.query_timeout {
        command
            .arg("--timeout-s")
            .arg(timeout.as_secs_f64().to_string());
    }
    let server = SpawnedServer::start(
        command,
        &format!("http://{bind}"),
        "/query",
        &fixtures.dir.join("server.log"),
        Duration::from_secs(30),
    )?;
    Ok(Box::new(server))
}

/// `de::serve::axum`'s server, in this process, which the kit reaches over a
/// socket; stopping the target shuts the server down.
struct AxumTarget {
    http: HttpTarget,
    server: Mutex<Option<AxumServer>>,
}

impl Target for AxumTarget {
    fn send(&self, request: http::Request<Vec<u8>>) -> anyhow::Result<KitResponse> {
        self.http.send(request)
    }

    fn server_process(&self) -> ServerProcess {
        self.http.server_process()
    }

    fn send_without_reading(
        &self,
        request: http::Request<Vec<u8>>,
    ) -> anyhow::Result<Option<Box<dyn Send>>> {
        self.http.send_without_reading(request)
    }

    fn stop(&self) {
        let server = self.server.lock().map(|mut server| server.take());
        if let Ok(Some(server)) = server {
            server.shutdown();
        }
    }
}

fn on_axum(fixtures: &FixtureSet, settings: &ServiceSettings) -> anyhow::Result<Box<dyn Target>> {
    let server = de::serve::axum::spawn(
        service(fixtures, settings)?,
        "127.0.0.1:0",
        &ServerConfig::default(),
    )?;
    let address = server.local_addrs()[0];
    Ok(Box::new(AxumTarget {
        http: HttpTarget::new(format!("http://{address}")).with_process(ServerProcess::InProcess),
        server: Mutex::new(Some(server)),
    }))
}

fn finish(report: &Report, file: &str) -> anyhow::Result<()> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(file);
    report.write(&path)?;
    eprintln!("{}", report.render());
    report.check()
}

#[test]
fn endpoint_kit() -> anyhow::Result<()> {
    let in_process = suite("de::serve::SparqlService, in process", true, &[])
        .allocator(&ALLOCATOR)
        .run(in_process)?;
    let over_http = suite("de serve, over HTTP", false, &[]).run(spawned)?;
    let axum = suite("de::serve::axum, over HTTP", true, &[])
        .allocator(&ALLOCATOR)
        .run(on_axum)?;
    // Every report is written before any is checked, so a failure in one
    // doesn't hide the others'.
    let checks = [
        finish(&in_process, "endpoint-kit-in-process.txt"),
        finish(&over_http, "endpoint-kit-http.txt"),
        finish(&axum, "endpoint-kit-axum.txt"),
    ];
    checks.into_iter().collect()
}
