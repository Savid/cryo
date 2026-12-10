use std::env;

use crate::args::Args;
use cryo_freeze::{ParseError, Source, SourceOptions};

pub(crate) async fn parse_source(args: &Args) -> Result<Source, ParseError> {
    let options = SourceOptions {
        rpc_url: parse_rpc_url(args)?,
        max_retries: args.max_retries,
        initial_backoff: args.initial_backoff,
        compute_units_per_second: args.compute_units_per_second,
        requests_per_second: args.requests_per_second,
        max_concurrent_requests: match args.max_concurrent_requests {
            Some(0) => None,
            Some(max) => Some(max),
            None => SourceOptions::default().max_concurrent_requests,
        },
        max_concurrent_chunks: match args.max_concurrent_chunks {
            Some(0) => None,
            Some(max) => Some(max),
            None => SourceOptions::default().max_concurrent_chunks,
        },
        inner_request_size: args.inner_request_size,
        max_response_bytes: None,
    };
    Source::connect(options).await.map_err(|e| ParseError::ParseError(e.to_string()))
}

pub(crate) fn parse_rpc_url(args: &Args) -> Result<String, ParseError> {
    // get MESC url
    let mesc_url = if mesc::is_mesc_enabled() {
        let endpoint = match &args.rpc {
            Some(url) => mesc::get_endpoint_by_query(url, Some("cryo")),
            None => mesc::get_default_endpoint(Some("cryo")),
        };
        match endpoint {
            Ok(endpoint) => endpoint.map(|endpoint| endpoint.url),
            Err(e) => {
                eprintln!("Could not load MESC data: {}", e);
                None
            }
        }
    } else {
        None
    };

    // use ETH_RPC_URL if no MESC url found
    let url = if let Some(url) = mesc_url {
        url
    } else if let Some(url) = &args.rpc {
        url.clone()
    } else if let Ok(url) = env::var("ETH_RPC_URL") {
        url
    } else {
        let message = "must provide --rpc or setup MESC or set ETH_RPC_URL";
        return Err(ParseError::ParseError(message.to_string()));
    };

    // prepend http or https if need be
    if !url.starts_with("http") & !url.starts_with("ws") & !url.ends_with(".ipc") {
        Ok("http://".to_string() + url.as_str())
    } else {
        Ok(url)
    }
}
