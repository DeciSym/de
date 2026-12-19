// Copyright (c) 2026, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).

//! Runs the `endpoint-kit` cases against `de serve` three ways: by calling
//! `de::serve::SparqlService` directly, against the `de` binary over a
//! socket, and against `de::serve::axum`'s server, in this process, over a
//! socket. The services built in this process also take the Graph Store
//! Protocol and SPARQL Update, through a writer and an executor that keep
//! each graph in an HDT file of its own, as a server built on `de` can; the
//! binary's run checks that `de serve` keeps answering 501 on `/store` and
//! `/update`.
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
    RequestBody, ServerConfig, ServiceOptions, SparqlService, StoreGraph, Triples, UpdateExecutor,
    Written, Yasgui, axum::AxumServer,
};
use endpoint_kit::{
    Capabilities, FixtureSet, HttpTarget, InProcess, KitResponse, PeakAlloc, Report, ServerProcess,
    ServiceSettings, SpawnedServer, Suite, Target,
};
use http::{HeaderValue, StatusCode, header::ALLOW};
use oxrdf::{NamedNode, Quad, Term, Triple};
use spareval::{DeleteInsertQuad, QueryEvaluator, QueryResults};
use spargebra::{
    GraphUpdateOperation, SparqlParser, Update, algebra::GraphTarget,
    term::GraphName as UpdateGraphName,
};
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[global_allocator]
static ALLOCATOR: PeakAlloc = PeakAlloc::new();

/// Every run turns CORS on, so that the CORS cases check `--cors`. `writes`
/// says whether the server takes the Graph Store Protocol and SPARQL Update.
fn suite(label: &str, writes: bool, expected_failures: &[(&'static str, &'static str)]) -> Suite {
    let capabilities = Capabilities {
        cors: true,
        graph_store: writes,
        update: writes,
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
/// the Graph Store Protocol and SPARQL Update written through an
/// [`HdtWriter`].
fn service(fixtures: &FixtureSet, settings: &ServiceSettings) -> anyhow::Result<SparqlService> {
    let mut options = ServiceOptions::default();
    options.cors = true;
    options.query_timeout = settings.query_timeout;
    // Canonical, as the paths the store gives are, so the writer can compare them.
    let location = build_store(fixtures)?.canonicalize()?;
    let dir = Arc::new(HdtDirectory::new(&location)?);
    let writer = HdtWriter {
        dir: Arc::clone(&dir),
        location,
    };
    Ok(SparqlService::new(dir)
        .with_options(options)
        .with_routes(Yasgui)
        .with_graph_store(writer.clone())
        .with_update(HdtUpdater(writer)))
}

/// Graph Store Protocol writes into the directory a service serves, each
/// graph an HDT file of its own, named after a hash of its IRI. `de serve`
/// has no writer; this one lets the kit's write cases check the service's
/// side of the protocol. Its default graph is the union of the others, so it
/// can't be written.
#[derive(Clone)]
struct HdtWriter {
    dir: Arc<HdtDirectory>,
    location: PathBuf,
}

impl HdtWriter {
    fn named(graph: &StoreGraph) -> Result<&NamedNode, HttpError> {
        match graph {
            StoreGraph::Named(graph) => Ok(graph),
            StoreGraph::Default => Err(read_only_default_graph()),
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

    /// The graphs there are now.
    fn graphs(&self) -> Result<Vec<NamedNode>, HttpError> {
        self.dir.refresh()?;
        let names = self
            .dir
            .store()
            .graph_names()
            .map_err(|e| failed("listing the graphs", &e))?;
        names
            .into_iter()
            .map(|name| NamedNode::new(name).map_err(|e| failed("listing the graphs", &e)))
            .collect()
    }

    /// Deletes `graph`'s file: false if it has none.
    fn remove(&self, graph: &NamedNode) -> Result<bool, HttpError> {
        let Some(file) = self.current_file(graph)? else {
            return Ok(false);
        };
        std::fs::remove_file(&file).map_err(|e| failed("removing the graph's file", &e))?;
        Ok(true)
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
        let file = self.file(graph);
        let mut hdt = de::create::nt_file_to_hdt_in_memory(nt.path(), &file)
            .map_err(|e| failed("building the graph's HDT", &e))?;
        de::hdt_meta::set_graph_iri_metadata_in_hdt(&mut hdt, graph.as_str())
            .map_err(|e| failed("naming the graph's HDT", &e))?;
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
        self.remove(Self::named(graph)?)
    }
}

/// SPARQL Update over the files an [`HdtWriter`] writes: every operation but
/// LOAD, which would fetch from the web. A change to a graph rewrites its
/// file, and the default graph, the union of the others, can't be written.
struct HdtUpdater(HdtWriter);

impl HdtUpdater {
    /// Runs `action` on each graph `target` names, for CLEAR and DROP. The
    /// default graph has no triples of its own to clear.
    fn each_graph(
        &self,
        target: &GraphTarget,
        silent: bool,
        action: impl Fn(&NamedNode) -> Result<(), HttpError>,
    ) -> Result<(), HttpError> {
        let graphs = match target {
            GraphTarget::NamedNode(graph) => {
                if self.0.current_file(graph)?.is_none() {
                    return if silent {
                        Ok(())
                    } else {
                        Err(HttpError::new(
                            StatusCode::NOT_FOUND,
                            format!("the graph {graph} does not exist"),
                        ))
                    };
                }
                vec![graph.clone()]
            }
            GraphTarget::DefaultGraph => Vec::new(),
            GraphTarget::NamedGraphs | GraphTarget::AllGraphs => self.0.graphs()?,
        };
        graphs.iter().try_for_each(action)
    }
}

impl UpdateExecutor for HdtUpdater {
    fn execute(&self, update: &Update) -> Result<(), HttpError> {
        let writer = &self.0;
        for operation in &update.operations {
            match operation {
                GraphUpdateOperation::InsertData { data } => {
                    let mut changes = Changes::default();
                    for quad in data {
                        let triple = Triple::new(
                            quad.subject.clone(),
                            quad.predicate.clone(),
                            quad.object.clone(),
                        );
                        changes.add(&quad.graph_name, triple)?;
                    }
                    changes.apply(writer)?;
                }
                GraphUpdateOperation::DeleteData { data } => {
                    let mut changes = Changes::default();
                    for quad in data {
                        let triple = Triple::new(
                            quad.subject.clone(),
                            quad.predicate.clone(),
                            Term::from(quad.object.clone()),
                        );
                        changes.remove(&quad.graph_name, triple)?;
                    }
                    changes.apply(writer)?;
                }
                GraphUpdateOperation::DeleteInsert {
                    delete,
                    insert,
                    using,
                    pattern,
                } => {
                    writer.dir.refresh()?;
                    let snapshot = writer
                        .dir
                        .store()
                        .get_snapshot(None)
                        .map_err(|e| failed("opening the data", &e))?;
                    let evaluator = QueryEvaluator::new();
                    let quads = evaluator
                        .prepare_delete_insert(
                            delete.clone(),
                            insert.clone(),
                            update.base_iri.clone(),
                            using.clone(),
                            pattern,
                        )
                        .execute(&snapshot)
                        .map_err(|e| failed("evaluating the update", &e))?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| failed("evaluating the update", &e))?;
                    // The files it read get rewritten next.
                    drop(snapshot);
                    let mut changes = Changes::default();
                    for quad in quads {
                        match quad {
                            DeleteInsertQuad::Delete(quad) => changes.remove_quad(quad)?,
                            DeleteInsertQuad::Insert(quad) => changes.add_quad(quad)?,
                        }
                    }
                    changes.apply(writer)?;
                }
                GraphUpdateOperation::Clear { graph, silent } => {
                    self.each_graph(graph, *silent, |graph| writer.write(graph, &[]).map(drop))?;
                }
                GraphUpdateOperation::Drop { graph, silent } => {
                    self.each_graph(graph, *silent, |graph| writer.remove(graph).map(drop))?;
                }
                GraphUpdateOperation::Create { graph, silent } => {
                    if writer.current_file(graph)?.is_none() {
                        writer.write(graph, &[])?;
                    } else if !silent {
                        return Err(HttpError::new(
                            StatusCode::CONFLICT,
                            format!("the graph {graph} already exists"),
                        ));
                    }
                }
                GraphUpdateOperation::Load { .. } => {
                    return Err(HttpError::new(
                        StatusCode::NOT_IMPLEMENTED,
                        "LOAD is not supported by this server",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// What an update operation does to each graph: the triples it removes, and
/// then those it adds.
#[derive(Default)]
struct Changes(HashMap<NamedNode, (HashSet<Triple>, Vec<Triple>)>);

impl Changes {
    fn graph(
        &mut self,
        graph: &UpdateGraphName,
    ) -> Result<&mut (HashSet<Triple>, Vec<Triple>), HttpError> {
        match graph {
            UpdateGraphName::NamedNode(graph) => Ok(self.0.entry(graph.clone()).or_default()),
            UpdateGraphName::DefaultGraph => Err(read_only_default_graph()),
        }
    }

    fn add(&mut self, graph: &UpdateGraphName, triple: Triple) -> Result<(), HttpError> {
        self.graph(graph)?.1.push(triple);
        Ok(())
    }

    fn remove(&mut self, graph: &UpdateGraphName, triple: Triple) -> Result<(), HttpError> {
        self.graph(graph)?.0.insert(triple);
        Ok(())
    }

    fn add_quad(&mut self, quad: Quad) -> Result<(), HttpError> {
        let graph = quad_graph(&quad)?;
        self.add(&graph, quad.into())
    }

    fn remove_quad(&mut self, quad: Quad) -> Result<(), HttpError> {
        let graph = quad_graph(&quad)?;
        self.remove(&graph, quad.into())
    }

    /// Rewrites each graph that changes. A graph that doesn't exist is
    /// created only if triples are added to it.
    fn apply(self, writer: &HdtWriter) -> Result<(), HttpError> {
        for (graph, (removed, added)) in self.0 {
            let exists = writer.current_file(&graph)?.is_some();
            let mut triples = if exists {
                writer.triples(&graph)?
            } else {
                Vec::new()
            };
            triples.retain(|triple| !removed.contains(triple));
            let mut seen: HashSet<Triple> = triples.iter().cloned().collect();
            triples.extend(
                added
                    .into_iter()
                    .filter(|triple| seen.insert(triple.clone())),
            );
            if exists || !triples.is_empty() {
                writer.write(&graph, &triples)?;
            }
        }
        Ok(())
    }
}

/// A quad's graph, as an update names it.
fn quad_graph(quad: &Quad) -> Result<UpdateGraphName, HttpError> {
    match &quad.graph_name {
        oxrdf::GraphName::NamedNode(graph) => Ok(UpdateGraphName::NamedNode(graph.clone())),
        oxrdf::GraphName::DefaultGraph => Ok(UpdateGraphName::DefaultGraph),
        oxrdf::GraphName::BlankNode(_) => Err(HttpError::new(
            StatusCode::BAD_REQUEST,
            "a graph can't be named by a blank node",
        )),
    }
}

fn read_only_default_graph() -> HttpError {
    HttpError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "the default graph is the union of the named graphs: write to one of those",
    )
    .with_header(ALLOW, HeaderValue::from_static("GET, HEAD"))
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
