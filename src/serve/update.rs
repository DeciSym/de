//! SPARQL Update on `/update`, run by an [`UpdateExecutor`] that a server
//! gives the service.

use super::{
    body::{RequestBody, ResponseBody},
    error::{HttpError, bad_request, internal_server_error, unsupported_media_type},
    negotiate::rdf_content_negotiation,
    protocol::{base_url, content_type, limited_body, limited_string_body, url_query},
    service::ServiceOptions,
};
use crate::service_description::{EndpointKind, generate_service_description};
use http::{Method, Request, Response, StatusCode, header::CONTENT_TYPE};
use oxrdf::NamedNode;
use spargebra::{GraphUpdateOperation, SparqlParser, Update, algebra::QueryDataset};
use std::sync::Arc;
use url::form_urlencoded;

/// Where SPARQL Update requests go: POST on `/update`, for a service given
/// an executor with
/// [`SparqlService::with_update`](super::SparqlService::with_update).
///
/// The service reads each request. It takes the update from the body or the
/// form, parses it with the request's URL as its base IRI, and puts the
/// protocol's `using-graph-uri` and `using-named-graph-uri` into its
/// operations, as USING and USING NAMED clauses would be. The executor runs
/// the parsed update, and the service then answers 204 No Content. It's
/// called on the request's thread, and may block.
pub trait UpdateExecutor: Send + Sync + 'static {
    /// Runs `update`'s operations, in order. An operation the executor
    /// can't run fails the update, with a status that says why, such as 501
    /// for one it doesn't support.
    fn execute(&self, update: &Update) -> Result<(), HttpError>;
}

/// An executor a server shares, such as with routes of its own.
impl<E: UpdateExecutor + ?Sized> UpdateExecutor for Arc<E> {
    fn execute(&self, update: &Update) -> Result<(), HttpError> {
        (**self).execute(update)
    }
}

/// Answers a request to `/update` with `executor`: POST runs an update, and
/// GET without one answers the update service's description.
pub(super) fn handle(
    executor: &dyn UpdateExecutor,
    request: &mut Request<RequestBody>,
    options: &ServiceOptions,
) -> Result<Response<ResponseBody>, HttpError> {
    match *request.method() {
        Method::POST => {
            let update = read_update(request, options)?;
            executor.execute(&update)?;
            Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(ResponseBody::Empty)
                .map_err(internal_server_error)
        }
        Method::GET => describe(request, options),
        _ => Err(HttpError::method_not_allowed(
            request.method(),
            "/update",
            &[Method::GET, Method::POST],
        )),
    }
}

/// The update service's description. An update sent with GET is a 400: the
/// protocol takes updates only by POST.
fn describe(
    request: &Request<RequestBody>,
    options: &ServiceOptions,
) -> Result<Response<ResponseBody>, HttpError> {
    if form_urlencoded::parse(url_query(request)).any(|(key, _)| key == "update") {
        return Err(bad_request(
            "SPARQL Update requests must be sent with POST, not GET",
        ));
    }
    let format = rdf_content_negotiation(request)?;
    let description =
        generate_service_description(format, EndpointKind::Update, options.union_default_graph)
            .map_err(internal_server_error)?;
    Response::builder()
        .header(CONTENT_TYPE, format.media_type())
        .body(description.into())
        .map_err(internal_server_error)
}

/// The update a POST carries, parsed, with the protocol's dataset put into
/// its operations.
fn read_update(
    request: &mut Request<RequestBody>,
    options: &ServiceOptions,
) -> Result<Update, HttpError> {
    let content_type = content_type(request).ok_or_else(|| bad_request("No Content-Type given"))?;
    let (mut update, form) = match content_type.as_str() {
        "application/sparql-update" => (
            Some(limited_string_body(request, options.max_body_bytes)?),
            Vec::new(),
        ),
        "application/x-www-form-urlencoded" => {
            (None, limited_body(request, options.max_body_bytes)?)
        }
        _ => return Err(unsupported_media_type(&content_type)),
    };
    let mut using_graph_uris = Vec::new();
    let mut using_named_graph_uris = Vec::new();
    for encoded in [url_query(request), form.as_slice()] {
        for (key, value) in form_urlencoded::parse(encoded) {
            match key.as_ref() {
                "update" => {
                    if update.is_some() {
                        return Err(bad_request("Multiple update parameters provided"));
                    }
                    update = Some(value.into_owned());
                }
                "using-graph-uri" => using_graph_uris.push(graph_iri(&value)?),
                "using-named-graph-uri" => using_named_graph_uris.push(graph_iri(&value)?),
                _ => (),
            }
        }
    }
    let update = update.ok_or_else(|| bad_request("You should set the 'update' parameter"))?;
    let mut update = SparqlParser::new()
        .with_base_iri(base_url(request))
        .map_err(|e| bad_request(format!("Invalid base IRI: {e}")))?
        .parse_update(&update)
        .map_err(|e| bad_request(format!("Invalid SPARQL update: {e}")))?;
    if !using_graph_uris.is_empty() || !using_named_graph_uris.is_empty() {
        // The protocol's dataset is each DELETE/INSERT's USING and USING
        // NAMED, and can't be given alongside the update's own; WITH sets a
        // dataset too.
        for operation in &mut update.operations {
            if let GraphUpdateOperation::DeleteInsert { using, .. } = operation {
                if using.is_some() {
                    return Err(bad_request(
                        "using-graph-uri and using-named-graph-uri can't be used with an update that has USING, USING NAMED or WITH",
                    ));
                }
                *using = Some(QueryDataset {
                    default: using_graph_uris.clone(),
                    named: Some(using_named_graph_uris.clone()),
                });
            }
        }
    }
    Ok(update)
}

fn graph_iri(value: &str) -> Result<NamedNode, HttpError> {
    NamedNode::new(value).map_err(|e| bad_request(format!("Invalid graph IRI {value}: {e}")))
}
