//! The Graph Store Protocol on `/store`: reading graphs with GET and HEAD,
//! and writing them with PUT, POST and DELETE through a [`GraphStoreWrite`].
//!
//! A request names a graph with `?graph=<iri>`, whose IRI resolves against
//! the request's URL, or the default graph with `?default`. A path under
//! `/store/` names the graph whose IRI is the request's own URL, without its
//! query (direct identification). `/store` with neither parameter is the
//! whole dataset.

use super::{
    body::{RequestBody, ResponseBody},
    dataset::{DatasetSelection, DatasetSource},
    error::{
        HttpError, bad_request, internal_server_error, not_implemented, unsupported_media_type,
    },
    negotiate::{dataset_content_negotiation, rdf_content_negotiation},
    protocol::{base_url, content_type, limited_body, url_query},
    service::ServiceOptions,
    stream::{ResultsAs, evaluate_query},
};
use http::{
    Method, Request, Response, StatusCode,
    header::{CONTENT_TYPE, LOCATION},
};
use oxiri::Iri;
use oxrdf::{BlankNode, NamedNode, Quad, Triple};
use oxrdfio::{RdfFormat, RdfParser};
use spargebra::SparqlParser;
use std::{fmt, sync::Arc};
use url::form_urlencoded;

/// The graph a Graph Store Protocol write changes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum StoreGraph {
    /// The default graph, named by `?default`.
    Default,
    /// A named graph: named by `?graph=<iri>` or by a path under `/store/`,
    /// or new, under an IRI the service chose for a POST to `/store`.
    Named(NamedNode),
}

impl fmt::Display for StoreGraph {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("the default graph"),
            Self::Named(graph) => write!(f, "the graph {graph}"),
        }
    }
}

/// The triples of a write's body, parsed as they're read.
///
/// An item is an error when the body isn't valid RDF in the format its
/// Content-Type names: a 400 for the client. The writer should return it,
/// and leave the graph as it was. No items follow an error, and the service
/// answers with it whatever the writer returns.
pub type Triples<'a> = dyn Iterator<Item = Result<Triple, HttpError>> + 'a;

/// Whether a write found its graph there already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// The graph is new: 201 Created.
    Created,
    /// The graph was there before: 204 No Content.
    Existed,
}

/// Where the Graph Store Protocol's writes go: PUT, POST and DELETE on
/// `/store`, for a service given a writer with
/// [`SparqlService::with_graph_store`](super::SparqlService::with_graph_store).
///
/// The service reads each request: it finds the graph, checks the
/// Content-Type, parses the body, and answers with the status the protocol
/// asks for. The writer changes the data where the service's
/// [`DatasetSource`] reads it, so that queries and GETs see the change once
/// the source next refreshes. Each method is called on the request's thread,
/// and may block.
pub trait GraphStoreWrite: Send + Sync + 'static {
    /// Replaces the graph's triples with `triples` (PUT), creating the
    /// graph if it doesn't exist.
    fn replace(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError>;

    /// Adds `triples` to the graph's (POST), creating the graph if it
    /// doesn't exist.
    fn merge(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError>;

    /// Deletes the graph (DELETE): `Ok(false)` if it doesn't exist, which
    /// the service answers with a 404.
    fn delete(&self, graph: &StoreGraph) -> Result<bool, HttpError>;
}

/// A writer a server shares, such as with an update executor that writes
/// the same files: the service holds one `Arc`, and the executor another.
impl<W: GraphStoreWrite + ?Sized> GraphStoreWrite for Arc<W> {
    fn replace(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError> {
        (**self).replace(graph, triples)
    }

    fn merge(&self, graph: &StoreGraph, triples: &mut Triples<'_>) -> Result<Written, HttpError> {
        (**self).merge(graph, triples)
    }

    fn delete(&self, graph: &StoreGraph) -> Result<bool, HttpError> {
        (**self).delete(graph)
    }
}

/// What a request to `/store` is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StoreTarget {
    /// `/store` alone: every graph, as a dataset.
    Dataset,
    /// `?default`: the default graph.
    DefaultGraph,
    /// `?graph=<iri>`, or a path under `/store/`: a named graph.
    NamedGraph(NamedNode),
}

/// Whether `path` is the Graph Store Protocol's: `/store`, or under `/store/`.
pub(super) fn is_store_path(path: &str) -> bool {
    path == "/store" || path.starts_with("/store/")
}

/// What the request names, from its path and its `graph` and `default`
/// parameters.
pub(super) fn store_target(request: &Request<RequestBody>) -> Result<StoreTarget, HttpError> {
    if request.uri().path() != "/store" {
        return resolve(request, "").map(StoreTarget::NamedGraph);
    }
    let mut graph = None;
    let mut default = false;
    for (key, value) in form_urlencoded::parse(url_query(request)) {
        match key.as_ref() {
            "graph" if graph.is_some() => {
                return Err(bad_request("Multiple graph parameters provided"));
            }
            "graph" => graph = Some(value.into_owned()),
            "default" => default = true,
            _ => (),
        }
    }
    match (graph, default) {
        (Some(_), true) => Err(bad_request(
            "Both graph and default parameters should not be set at the same time",
        )),
        (Some(graph), false) => resolve(request, &graph).map(StoreTarget::NamedGraph),
        (None, true) => Ok(StoreTarget::DefaultGraph),
        (None, false) => Ok(StoreTarget::Dataset),
    }
}

/// `iri` resolved against the request's URL, without its query.
fn resolve(request: &Request<RequestBody>, iri: &str) -> Result<NamedNode, HttpError> {
    let base = Iri::parse(base_url(request))
        .map_err(|e| bad_request(format!("Invalid request URL: {e}")))?;
    let resolved = base
        .resolve(iri)
        .map_err(|e| bad_request(format!("Invalid graph IRI {iri}: {e}")))?;
    Ok(NamedNode::new_unchecked(resolved.into_inner()))
}

/// Answers GET or HEAD on `/store`: the graph the request names, or every
/// graph, in the format its Accept header asks for. A named graph that
/// doesn't exist is a 404. The default graph is the union of every graph if
/// the service's default graph is.
pub(super) fn read(
    source: &Arc<dyn DatasetSource>,
    request: &Request<RequestBody>,
    options: &ServiceOptions,
) -> Result<Response<ResponseBody>, HttpError> {
    let target = store_target(request)?;
    source.refresh()?;
    let (query, selection, format, results_as) = match &target {
        StoreTarget::NamedGraph(graph) => {
            if !source.contains_graph(graph)? {
                return Err(HttpError::new(
                    StatusCode::NOT_FOUND,
                    format!("The graph {graph} does not exist"),
                ));
            }
            let selection = DatasetSelection {
                named_graph_uris: vec![graph.as_str().to_owned()],
                ..DatasetSelection::default()
            };
            (
                format!("CONSTRUCT {{ ?s ?p ?o }} WHERE {{ GRAPH {graph} {{ ?s ?p ?o }} }}"),
                selection,
                rdf_content_negotiation(request)?,
                ResultsAs::Negotiated,
            )
        }
        StoreTarget::DefaultGraph => (
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }".to_owned(),
            DatasetSelection {
                union_default_graph: options.union_default_graph,
                ..DatasetSelection::default()
            },
            rdf_content_negotiation(request)?,
            ResultsAs::Negotiated,
        ),
        // The default graph's own triples, then every named graph's. A
        // union default graph would repeat the named graphs, so it isn't one
        // here.
        StoreTarget::Dataset => {
            let format = dataset_content_negotiation(request)?;
            (
                "SELECT ?s ?p ?o ?g WHERE { { ?s ?p ?o } UNION { GRAPH ?g { ?s ?p ?o } } }"
                    .to_owned(),
                DatasetSelection::default(),
                format,
                ResultsAs::Quads(format),
            )
        }
    };
    if request.method() == Method::HEAD {
        return Response::builder()
            .header(CONTENT_TYPE, format.media_type())
            .body(ResponseBody::Empty)
            .map_err(internal_server_error);
    }
    let query = SparqlParser::new()
        .parse_query(&query)
        .map_err(internal_server_error)?;
    evaluate_query(
        source,
        query,
        selection,
        request,
        options.query_timeout,
        results_as,
    )
}

/// Answers PUT, POST or DELETE on `/store` with `writer`.
///
/// PUT replaces a graph, POST adds to one, and DELETE deletes one. A POST
/// to `/store` itself creates a graph under a new IRI below `/store/`, and
/// answers 201 with the IRI as its Location.
pub(super) fn write(
    writer: &dyn GraphStoreWrite,
    request: &mut Request<RequestBody>,
    options: &ServiceOptions,
) -> Result<Response<ResponseBody>, HttpError> {
    let target = store_target(request)?;
    let method = request.method().clone();
    if method == Method::DELETE {
        let graph = written_graph(target, &method)?;
        return if writer.delete(&graph)? {
            empty_response(StatusCode::NO_CONTENT)
        } else {
            Err(HttpError::new(
                StatusCode::NOT_FOUND,
                format!("{graph} does not exist"),
            ))
        };
    }
    let (graph, location) = match target {
        StoreTarget::Dataset if method == Method::POST => {
            let graph = resolve(
                request,
                &format!("/store/{}", BlankNode::default().as_str()),
            )?;
            (StoreGraph::Named(graph.clone()), Some(graph))
        }
        target => (written_graph(target, &method)?, None),
    };
    let content_type = content_type(request).ok_or_else(|| bad_request("No Content-Type given"))?;
    let format = RdfFormat::from_media_type(&content_type)
        .ok_or_else(|| unsupported_media_type(&content_type))?;
    let body = limited_body(request, options.max_body_bytes)?;
    let mut parser = RdfParser::from_format(format).without_named_graphs();
    if let StoreGraph::Named(graph) = &graph {
        // Relative IRIs in the body resolve against the graph's IRI.
        parser = parser
            .with_base_iri(graph.as_str())
            .map_err(|e| bad_request(format!("Invalid graph IRI {graph}: {e}")))?;
    }
    let mut triples = ParsedTriples {
        quads: parser.for_reader(body.as_slice()),
        error: None,
    };
    let written = if method == Method::PUT {
        writer.replace(&graph, &mut triples)
    } else {
        writer.merge(&graph, &mut triples)
    };
    // An invalid body is the client's error, whatever the writer did with it.
    if let Some(error) = triples.error {
        return Err(error);
    }
    let written = written?;
    match location {
        Some(graph) => Response::builder()
            .status(StatusCode::CREATED)
            .header(LOCATION, graph.as_str())
            .body(ResponseBody::Empty)
            .map_err(internal_server_error),
        None => empty_response(match written {
            Written::Created => StatusCode::CREATED,
            Written::Existed => StatusCode::NO_CONTENT,
        }),
    }
}

/// The graph a write names: `/store` alone is the whole store, which PUT
/// and DELETE don't replace or delete here.
fn written_graph(target: StoreTarget, method: &Method) -> Result<StoreGraph, HttpError> {
    match target {
        StoreTarget::NamedGraph(graph) => Ok(StoreGraph::Named(graph)),
        StoreTarget::DefaultGraph => Ok(StoreGraph::Default),
        StoreTarget::Dataset => Err(not_implemented(format!(
            "{method} on the whole store is not supported by this server: name a graph with ?graph= or ?default"
        ))),
    }
}

fn empty_response(status: StatusCode) -> Result<Response<ResponseBody>, HttpError> {
    Response::builder()
        .status(status)
        .body(ResponseBody::Empty)
        .map_err(internal_server_error)
}

/// A body's quads as [`Triples`]: each one's triple, until the first error,
/// which it keeps for the service to answer with.
struct ParsedTriples<I> {
    quads: I,
    error: Option<HttpError>,
}

impl<I, E> Iterator for ParsedTriples<I>
where
    I: Iterator<Item = Result<Quad, E>>,
    E: fmt::Display,
{
    type Item = Result<Triple, HttpError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.error.is_some() {
            return None;
        }
        Some(match self.quads.next()? {
            Ok(quad) => Ok(quad.into()),
            Err(e) => {
                let error = bad_request(format!("Invalid RDF in the request body: {e}"));
                self.error = Some(error.clone());
                Err(error)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(uri: &str) -> Result<StoreTarget, HttpError> {
        store_target(&Request::get(uri).body(RequestBody::empty()).unwrap())
    }

    fn named(iri: &str) -> StoreTarget {
        StoreTarget::NamedGraph(NamedNode::new(iri).unwrap())
    }

    #[test]
    fn a_graph_parameter_names_a_graph() {
        assert_eq!(
            target("http://localhost/store?graph=http%3A%2F%2Fexample.org%2Fg").unwrap(),
            named("http://example.org/g")
        );
    }

    #[test]
    fn a_relative_graph_resolves_against_the_request() {
        assert_eq!(
            target("http://localhost:7878/store?graph=/store/person/1.ttl").unwrap(),
            named("http://localhost:7878/store/person/1.ttl")
        );
    }

    #[test]
    fn a_path_under_store_is_the_graph_iri() {
        assert_eq!(
            target("http://localhost/store/person/1.ttl?ignored=1").unwrap(),
            named("http://localhost/store/person/1.ttl")
        );
    }

    #[test]
    fn default_and_dataset() {
        assert_eq!(
            target("http://localhost/store?default").unwrap(),
            StoreTarget::DefaultGraph
        );
        assert_eq!(
            target("http://localhost/store").unwrap(),
            StoreTarget::Dataset
        );
    }

    #[test]
    fn graph_and_default_together_are_a_bad_request() {
        let error =
            target("http://localhost/store?graph=http://example.org/g&default").unwrap_err();
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn two_graphs_are_a_bad_request() {
        let error =
            target("http://localhost/store?graph=http://example.org/a&graph=http://example.org/b")
                .unwrap_err();
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn only_store_and_its_subpaths_are_store_paths() {
        assert!(is_store_path("/store"));
        assert!(is_store_path("/store/a"));
        assert!(!is_store_path("/stored"));
        assert!(!is_store_path("/storex/a"));
    }
}
