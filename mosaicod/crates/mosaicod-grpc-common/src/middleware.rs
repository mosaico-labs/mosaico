//! The Tower middleware authenticating the requests.

use std::{
    sync::Arc,
    task::{Context, Poll},
};

use mosaicod_core::{self as core, types::authorization::Endpoint};
use tower::{Layer, Service};

use crate::{
    auth_context::{AuthContext, Authenticated},
    authenticator::{Authenticator, BoxFuture},
    error::{PublicErrorGrpcExt, Result},
};

// Skeleton from: https://github.com/hyperium/tonic/blob/master/examples/src/tower/server.rs

/// Methods served without authentication: the gRPC health checking protocol, since
/// orchestrator probes (e.g. Kubernetes `grpc:` probes) can't send credentials. Matched against
/// the exact request path, so every other method is still authenticated.
const PUBLIC_METHODS: [&str; 2] = [
    "/grpc.health.v1.Health/Check",
    "/grpc.health.v1.Health/Watch",
];

/// Tower layer authenticating every request, except the gRPC health checks, with an
/// [`Authenticator`], and injecting the resulting authorizer in the request, for
/// [`auth_context`] to read.
#[derive(Clone)]
pub struct AuthLayer {
    authenticator: Arc<dyn Authenticator>,
}

impl AuthLayer {
    pub fn new(authenticator: Arc<dyn Authenticator>) -> Self {
        Self { authenticator }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        AuthMiddleware {
            inner: service,
            authenticator: self.authenticator.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    authenticator: Arc<dyn Authenticator>,
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for AuthMiddleware<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        // See: https://docs.rs/tower/latest/tower/trait.Service.html#be-careful-when-cloning-inner-services
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);

        // No authorizer is injected: these methods don't need one, and any handler asking
        // for it gets an internal error.
        if PUBLIC_METHODS.contains(&req.uri().path()) {
            return Box::pin(inner.call(req));
        }

        let authenticator = self.authenticator.clone();
        // Cloned so that the future doesn't borrow the request, whose body may not be `Sync`.
        let headers = req.headers().clone();

        Box::pin(async move {
            let authenticated = authenticator.authenticate(&headers).await;
            match authenticated {
                Ok(authorizer) => {
                    req.extensions_mut().insert(Authenticated::new(authorizer));
                    let response = inner.call(req).await?;
                    Ok(response)
                }
                // Refused credentials are not logged, to not flood the logs.
                Err(err) if err.grpc_code() == tonic::Code::Unauthenticated => {
                    Ok(err.to_status().into_http())
                }
                Err(err) => Ok(err.log_to_status().into_http()),
            }
        })
    }
}

/// Returns the authorization of `req` for a call to `endpoint`, built from the authorizer that
/// [`AuthMiddleware`] injected in `req`.
///
/// # Errors
///
/// Returns an internal error if there is none: every endpoint is served behind
/// [`AuthMiddleware`], so it means the server is wired wrongly.
pub fn auth_context<T>(req: &tonic::Request<T>, endpoint: Endpoint) -> Result<AuthContext> {
    req.extensions()
        .get::<Authenticated>()
        .map(|authenticated| authenticated.for_endpoint(endpoint))
        .ok_or_else(|| {
            core::Error::internal(Some(
                "the request reached an endpoint without being authenticated".to_owned(),
            ))
            .into()
        })
}
