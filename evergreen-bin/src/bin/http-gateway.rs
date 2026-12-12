//! Evergreen HTTP+JSON Gateway
use eg::date;
use eg::idl;
use eg::osrf::conf;
use eg::osrf::logging::Logger;
use eg::EgResult;
use eg::EgValue;
use evergreen as eg;
use std::any::Any;
use std::env;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use url::Url;

const BUFSIZE: usize = 1024;
const DEFAULT_PORT: u16 = 9682;
const DEFAULT_ADDRESS: &str = "127.0.0.1";
const DUMMY_BASE_URL: &str = "http://localhost";
const HTTP_CONTENT_TYPE: &str = "Content-Type: text/json";

/// Max time we'll wait for a reply from an OpenSRF request.
/// Keep this value large and assume the proxy (eg. nginx) we sit
/// behind had sane read/write timeouts
const OSRF_RELAY_TIMEOUT: u64 = 300;
const GATEWAY_POLL_TIMEOUT: u64 = 5;

struct GatewayRequest {
    stream: TcpStream,
    address: SocketAddr,
    start_time: date::EgDate,
}

impl GatewayRequest {
    pub fn downcast(h: &mut Box<dyn mptc::Request>) -> &mut GatewayRequest {
        h.as_any_mut()
            .downcast_mut::<GatewayRequest>()
            .expect("GatewayRequest::downcast() given wrong type!")
    }
}

impl mptc::Request for GatewayRequest {
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

#[derive(Debug)]
struct ParsedGatewayRequest {
    service: String,
    method: Option<eg::osrf::message::MethodCall>,
    format: idl::DataFormat,
    http_method: String,
    /// The locale the request asks for, if any; see request_locale().
    locale: Option<String>,
}

/// Just the stuff we need.
struct ParsedHttpRequest {
    path: String,
    method: String,
    /// Only POST requests will have an HTTP body
    body: Option<String>,
    /// The X-OpenSRF-Language header's value.
    opensrf_language: Option<String>,
    /// The Accept-Language header's value.
    accept_language: Option<String>,
}

struct GatewayHandler {
    bus: Option<eg::osrf::bus::Bus>,
    partial_buffer: Option<String>,
}

impl GatewayHandler {
    /// Mutable OpenSRF Bus ref
    ///
    /// Panics if the bus is not yet setup, which happens in worker_start()
    fn bus(&mut self) -> &mut eg::osrf::bus::Bus {
        self.bus.as_mut().unwrap()
    }

    fn handle_request(&mut self, request: &mut GatewayRequest) -> EgResult<()> {
        // For now we asssume any error is the result of a bad request.
        // We could make the various read/parsers return something
        // more meaningful to separate, e.g., 4XX and 5XX errors.
        let mut response = eg::hash! {
            "status": 400,
            "payload": [],
        };

        let mut http_req = None;

        match self.read_request(request) {
            Ok(htreq) => match self.parse_request(htreq) {
                Ok(hreq) => {
                    http_req = Some(hreq);

                    // Every new request gets its own log trace.
                    Logger::mk_log_trace();

                    // Log the call before we relay it to OpenSRF in case the
                    // request exits early on a failure.
                    self.log_request(request, http_req.as_ref().unwrap());

                    match self.relay_to_osrf(http_req.as_mut().unwrap()) {
                        Ok(list) => {
                            response["payload"] = EgValue::Array(list);
                            response["status"] = EgValue::from(200);
                        }
                        Err(e) => log::error!("relay_to_osrf() failed: {e}"),
                    }
                }
                Err(e) => log::error!("parse_request() failed: {e}"),
            },
            Err(e) => {
                // Failure to read indicates we've likely lost the connection
                // to the HTTP client.  No need to craft a response.
                log::error!("read_request() failed: {e}");
                return Err(e);
            }
        }

        let data = response.to_json_string()?;
        let length = format!("Content-Length: {}", data.len());

        let leader = if response["status"] == EgValue::Number(200.into()) {
            "HTTP/1.1 200 OK"
        } else {
            "HTTP/1.1 400 Bad Request"
        };

        // It's possible http_req failed to parse successfully
        let http_method = match http_req.as_ref() {
            Some(req) => req.http_method.as_str(),
            None => "GET",
        };

        let response = match http_method {
            "HEAD" => format!("{leader}\r\n{HTTP_CONTENT_TYPE}\r\n{length}\r\n\r\n"),
            "GET" | "POST" => format!("{leader}\r\n{HTTP_CONTENT_TYPE}\r\n{length}\r\n\r\n{data}"),
            _ => "HTTP/1.1 405 Method Not Allowed\r\n".to_string(),
        };

        if let Err(e) = request.stream.write_all(response.as_bytes()) {
            return Err(format!("Error writing to client: {e}").into());
        }

        let duration = date::now() - request.start_time;
        let millis = (duration.num_milliseconds() as f64) / 1000.0;

        log::debug!("[{}] Request duration: {:.3}s", request.address, millis);

        Ok(())
    }

    fn relay_to_osrf(&mut self, request: &mut ParsedGatewayRequest) -> EgResult<Vec<EgValue>> {
        let recipient = eg::osrf::addr::BusAddress::for_bare_service(&request.service);

        // Send every request to the router on our gateway domain.
        let router = eg::osrf::addr::BusAddress::for_router(
            conf::config().gateway().unwrap().router_name(),
            conf::config().gateway().unwrap().domain().name(),
        );

        // Avoid cloning the method which could be a big pile o' JSON.
        // We know method is non-None here.
        let method = request.method.take().unwrap();

        use_locale(request.locale.as_deref());

        // Unique thread used to correlate the responses below with this
        // specific request.
        let thread = eg::util::random_number(16);

        // Workers (and their bus) are reused across requests.  Discard any
        // partial-message buffer left over from a prior request (e.g. one
        // whose client disconnected mid-stream) so it can't bleed into this
        // request's response.
        self.partial_buffer = None;

        let tm = eg::osrf::message::TransportMessage::with_body(
            recipient.as_str(),
            self.bus().address().as_str(),
            &thread,
            eg::osrf::message::Message::new(
                eg::osrf::message::MessageType::Request,
                1, // thread trace
                eg::osrf::message::Payload::Method(method),
            ),
        );

        self.bus().send_to(tm, router.as_str())?;

        let mut replies: Vec<EgValue> = Vec::new();

        loop {
            // A request can result in any number of response messages.
            let tm = match self.bus().recv(OSRF_RELAY_TIMEOUT, None)? {
                Some(r) => r,
                None => return Ok(replies), // Timeout
            };

            // Only process replies that belong to this request's thread.
            //
            // Because workers and their bus are reused, a reply from an
            // earlier request can still be sitting in our queue -- e.g. when
            // a client cancels an in-flight request (a cancelled autocomplete
            // lookup, say), the OpenSRF call still runs and delivers its reply
            // here.  Without this check that stray reply would be mis-read as
            // the response to the current request, crossing responses between
            // unrelated requests.
            if tm.thread() != thread.as_str() {
                log::warn!(
                    "Discarding stray bus message for thread={} while handling thread={}",
                    tm.thread(),
                    thread
                );
                continue;
            }

            let mut complete = false;
            let mut batch = self.extract_osrf_responses(&request.format, &mut complete, tm)?;

            replies.append(&mut batch);

            if complete {
                // Received a Message-Complete status
                return Ok(replies);
            }
        }
    }

    /// Extract API response values from each response message body.
    ///
    /// Returns Err if we receive an unexpected status/response value.
    fn extract_osrf_responses(
        &mut self,
        format: &idl::DataFormat,
        complete: &mut bool,
        mut tm: eg::osrf::message::TransportMessage,
    ) -> EgResult<Vec<EgValue>> {
        let mut replies: Vec<EgValue> = Vec::new();

        for mut resp in tm.body_mut().drain(..) {
            if let eg::osrf::message::Payload::Result(result) = resp.payload_mut() {
                let mut content = result.take_content();

                if result.status() == &eg::osrf::message::MessageStatus::Partial {
                    let buf = match self.partial_buffer.as_mut() {
                        Some(b) => b,
                        None => {
                            self.partial_buffer = Some(String::new());
                            self.partial_buffer.as_mut().unwrap()
                        }
                    };

                    // The content of a partial message is a parital raw
                    // JSON string, representing a sub-chunk of the JSON
                    // value response as a whole.  These chunks are not
                    // parseable as JSON values.  Toss them on the buffer
                    // for later parsing.
                    if let Some(chunk) = content.as_str() {
                        buf.push_str(chunk);
                    }

                    // Not enough data yet to create a reply.  Keep reading,
                    // which may involve future calls to extract_osrf_responses()
                    continue;
                } else if result.status() == &eg::osrf::message::MessageStatus::PartialComplete {
                    // Take + clear the partial buffer.
                    let mut buf = self.partial_buffer.take().unwrap_or_default();

                    // Append any trailing content if available.
                    if let Some(chunk) = content.as_str() {
                        buf.push_str(chunk);
                    }

                    // Parse the collected chunks as a the final JSON value.
                    content = EgValue::parse(&buf)
                        .map_err(|e| format!("Error reconstituting partial message: {e}"))?;
                }

                if format.is_hash() {
                    // JSON replies arrive from opensrf as Fieldmapper-encoded
                    // objects.  Decode them into flat hashes for the caller.
                    content.to_classed_hash();

                    if format == &idl::DataFormat::Hash {
                        // If the caller specifically requests the Hash
                        // format remove all the null hash values as well.
                        content.scrub_hash_nulls();
                    }
                }

                replies.push(content);
            } else if let eg::osrf::message::Payload::Status(stat) = resp.payload() {
                match stat.status() {
                    eg::osrf::message::MessageStatus::Complete => {
                        *complete = true;
                    }
                    eg::osrf::message::MessageStatus::Ok
                    | eg::osrf::message::MessageStatus::Continue => {
                        // Keep reading in case there's more data in the message.
                    }
                    _ => {
                        return Err(
                            format!("Unsupported message status: '{}'", stat.status()).into()
                        )
                    }
                }
            }
        }

        Ok(replies)
    }

    /// Pulls the raw request content from the socket and returns it
    /// as a String.
    fn read_request(&mut self, request: &mut GatewayRequest) -> EgResult<ParsedHttpRequest> {
        // It's assumed we don't need a timeout on the tcpstream for
        // any reads because we sit behind a proxy-like thing
        // (e.g. nginx) that applies reasonable read/write timeouts
        // for HTTP clients.

        let mut header_byte_count = 0;
        let mut parsed_req = None;
        let mut content_length = 0;
        let mut chars: Vec<u8> = Vec::new();

        loop {
            // Pull a chunk of bytes from the stream and see what we can
            // do with it.
            let mut buffer = [0u8; BUFSIZE];

            let num_bytes = request
                .stream
                .read(&mut buffer)
                .map_err(|e| format!("Error reading HTTP stream: {e}"))?;

            log::trace!("Read {num_bytes} from the TCP stream");

            if num_bytes == 0 {
                // If we read zero bytes here it means the remote has
                // ungracefully disconnected and left us w/ a dead socket.
                return Err("HTTP client disconnected".into());
            }

            chars.extend_from_slice(&buffer[..num_bytes]);

            if parsed_req.is_none() {
                // Parse the headers and extract the values we care about.

                let mut headers = [httparse::EMPTY_HEADER; 64];
                let mut req = httparse::Request::new(&mut headers);

                log::trace!(
                    "Parsing chars: {}",
                    String::from_utf8_lossy(chars.as_slice())
                );

                let res = req
                    .parse(chars.as_slice())
                    .map_err(|e| format!("Error readong HTTP headers: {e}"))?;

                if res.is_partial() {
                    // We haven't read enough header data yet.
                    // Go back to pulling bytes from the socket.
                    continue;
                }

                // httparse::Result contains the byte count of the header
                // once full parsed.
                header_byte_count = res.unwrap();

                let mut opensrf_language = None;
                let mut accept_language = None;

                for header in req.headers.iter() {
                    let value = || String::from_utf8_lossy(header.value).to_string();
                    match header.name.to_lowercase().as_str() {
                        "content-length" => {
                            if let Ok(size) = value().parse::<usize>() {
                                content_length = size;
                            }
                        }
                        "x-opensrf-language" => opensrf_language = Some(value()),
                        "accept-language" => accept_language = Some(value()),
                        _ => {}
                    }
                }

                let method = req
                    .method
                    .map(|v| v.to_string())
                    .ok_or("Invalid HTTP request".to_string())?;

                let path = req
                    .path
                    .map(|v| v.to_string())
                    .ok_or("Invalid HTTP request".to_string())?;

                parsed_req = Some(ParsedHttpRequest {
                    method,
                    path,
                    body: None,
                    opensrf_language,
                    accept_language,
                });
            }

            if chars.len() == header_byte_count {
                // We have read zero bytes of body data.
                // There may be none to read.

                if content_length == 0 {
                    return Ok(parsed_req.take().unwrap());
                }

                // We have a non-zero content-length.
                // Keep reading data.
                continue;
            }

            let body_bytes = &chars[header_byte_count..];
            let body_byte_count = body_bytes.len();

            log::trace!("Read {body_byte_count} body bytes, want {content_length}");

            if body_byte_count == content_length {
                // We've read all the body data.
                let mut parsed_req = parsed_req.take().unwrap();

                parsed_req.body = Some(String::from_utf8_lossy(body_bytes).to_string());

                return Ok(parsed_req);
            }

            if body_byte_count > content_length {
                return Err("Content exceeds Content-Length header value"
                    .to_string()
                    .into());
            }

            // Keep reading data until body_byte_count >= content_length
        }
    }

    /// Translate a raw gateway request String into a ParsedGatewayRequest.
    ///
    /// * `request` - Full HTTP request text including headers, etc.
    ///
    /// Returns Err if the request cannot be translated.
    fn parse_request(&self, http_req: ParsedHttpRequest) -> EgResult<ParsedGatewayRequest> {
        let url_params = match http_req.body {
            // POST params are in the body
            Some(b) => format!("{}?{}", DUMMY_BASE_URL, b),
            // GET Params are in the path.
            None => format!("{}{}", DUMMY_BASE_URL, http_req.path),
        };

        let parsed_url =
            Url::parse(&url_params).map_err(|e| format!("Error parsing request params: {e}"))?;

        let mut method: Option<String> = None;
        let mut service: Option<String> = None;
        let mut locale: Option<String> = None;
        let mut params: Vec<EgValue> = Vec::new();
        let mut format = idl::DataFormat::Fieldmapper;

        // First see if the caller requested a format so we can
        // apply the needed changes while parsing the data below.
        for (k, v) in parsed_url.query_pairs() {
            if k.as_ref() == "format" {
                format = v.as_ref().into();
            }
        }

        for (k, v) in parsed_url.query_pairs() {
            match k.as_ref() {
                "method" => method = Some(v.to_string()),
                "service" => service = Some(v.to_string()),
                "locale" => locale = Some(v.to_string()),
                "param" => {
                    let jval = serde_json::from_str(&v)
                        .map_err(|e| format!("Cannot parse parameter: {e} : {v}"))?;

                    let val = if format.is_hash() {
                        // Caller is sending flat-hash parameters.
                        // Translate them into Fieldmapper parameters
                        // before relaying them to opensrf.
                        EgValue::from_classed_json_hash(jval)?
                    } else {
                        // Caller is sending array-based Fieldmapper IDL value.
                        EgValue::from_json_value(jval)?
                    };

                    params.push(val);
                }
                _ => {} // ignore other stuff
            }
        }

        let method = method
            .as_ref()
            .ok_or("Request contains no method name".to_string())?;

        let service = service.ok_or("Request contains no service name".to_string())?;

        let osrf_method = eg::osrf::message::MethodCall::new(method, params);

        let locale = request_locale(
            locale.as_deref(),
            http_req.opensrf_language.as_deref(),
            http_req.accept_language.as_deref(),
        );

        Ok(ParsedGatewayRequest {
            format,
            service,
            method: Some(osrf_method),
            http_method: http_req.method.to_string(),
            locale,
        })
    }

    fn log_request(&self, request: &GatewayRequest, req: &ParsedGatewayRequest) {
        let method = req.method.as_ref().unwrap();

        let log_params = eg::util::stringify_params(
            method.method(),
            method.params(),
            conf::config().log_protect(),
        );

        log::info!(
            "ACT:[{}] {} {} {}",
            request.address,
            req.service,
            method.method(),
            log_params
        );

        if let Some(locale) = req.locale.as_deref() {
            log::debug!("[{}] Requested locale: {locale}", request.address);
        }

        // Also log as INFO e.g. gateway.xx.log
        log::info!(
            "[{}] {} {} {}",
            request.address,
            req.service,
            method.method(),
            log_params
        );
    }
}

impl mptc::RequestHandler for GatewayHandler {
    fn worker_start(&mut self) -> Result<(), String> {
        let gconf = conf::config().gateway().expect("Gateway Config Required");
        let bus = eg::osrf::bus::Bus::new(gconf)?;
        self.bus = Some(bus);
        Ok(())
    }

    fn worker_end(&mut self) -> Result<(), String> {
        // Bus will be cleaned up on thread exit -> Drop
        Ok(())
    }

    fn process(&mut self, mut request: Box<dyn mptc::Request>) -> Result<(), String> {
        let request = GatewayRequest::downcast(&mut request);

        log::debug!("[{}] Gateway request received", request.address);

        let result = self.handle_request(request);

        // Always try to shut down the request stream regardless of
        // what happened in our request handler.
        request
            .stream
            .shutdown(std::net::Shutdown::Both)
            .map_err(|e| format!("Error shutting down worker stream socket: {e}"))?;

        result.map_err(|e| format!("{e}"))
    }
}

/// The locale a request asks for, as the C gateway (osrf_json_gateway.c)
/// finds it: the `locale` parameter, else the X-OpenSRF-Language header,
/// else Accept-Language, taking the first of a list.  Unlike the C
/// gateway, a language tag's parameters (`;q=0.8`) are dropped, which
/// the locale check in set_thread_locale() would otherwise refuse.
fn request_locale(
    param: Option<&str>,
    opensrf_language: Option<&str>,
    accept_language: Option<&str>,
) -> Option<String> {
    let value = param.or(opensrf_language).or(accept_language)?;
    let first = value.split(',').next().unwrap_or_default();
    let tag = first.split(';').next().unwrap_or_default().trim();
    (!tag.is_empty()).then(|| tag.to_string())
}

/// Send this thread's next request in `locale`, or the default.
///
/// The locale is read from the thread when a message is serialized.
/// Workers are reused across requests, and parsing a reply adopts the
/// reply's locale, so every request starts from the default.  An
/// invalid locale is logged, and the default kept.
fn use_locale(locale: Option<&str>) {
    eg::osrf::message::reset_thread_locale();
    if let Some(locale) = locale {
        eg::osrf::message::set_thread_locale(locale);
    }
}

struct GatewayStream {
    listener: TcpListener,
}

impl GatewayStream {
    fn new(address: &str, port: u16) -> EgResult<Self> {
        log::info!("EG Gateway listening at {address}:{port}");

        let listener =
            eg::util::tcp_listener(&format!("{address}:{port}"), GATEWAY_POLL_TIMEOUT)
                .map_err(|e| format!("Cannot listen for connections on {address}:{port} {e}"))?;

        let stream = GatewayStream { listener };

        Ok(stream)
    }
}

impl mptc::RequestStream for GatewayStream {
    /// Returns the next client request stream.
    fn next(&mut self) -> Result<Option<Box<dyn mptc::Request>>, String> {
        let (stream, address) = match self.listener.accept() {
            Ok((s, a)) => (s, a),
            Err(e) => match e.kind() {
                // socket read timeout.
                std::io::ErrorKind::WouldBlock => return Ok(None),
                _ => return Err(format!("accept() failed: {e}")),
            },
        };

        let request = GatewayRequest {
            stream,
            address,
            start_time: date::now(),
        };

        Ok(Some(Box::new(request)))
    }

    fn new_handler(&mut self) -> Box<dyn mptc::RequestHandler> {
        let handler = GatewayHandler {
            bus: None,
            partial_buffer: None,
        };

        Box::new(handler)
    }

    fn reload(&mut self) -> Result<(), String> {
        // We have no config file to reload.
        Ok(())
    }

    fn shutdown(&mut self) {
        // Our wokers only handle one request, then exit.  No
        // need to notify them of emminent shutdown.
    }
}

fn main() {
    let address = env::var("EG_HTTP_GATEWAY_ADDRESS").unwrap_or(DEFAULT_ADDRESS.to_string());

    let port = match env::var("EG_HTTP_GATEWAY_PORT") {
        Ok(v) => v.parse::<u16>().expect("Invalid port number"),
        _ => DEFAULT_PORT,
    };

    let init_ops = eg::init::InitOptions {
        // As a gateway, we generally won't have access to the host
        // settings, since that's typically on a private domain.
        skip_host_settings: true,

        // Skip logging so we can use the loging config in
        // the gateway() config instead.
        skip_logging: true,
        appname: Some(String::from("http-gateway")),
    };

    // Connect to OpenSRF, parse the IDL
    // NOTE: Since we are not fetching host settings, we use
    // the default IDL path unless it's overridden with the
    // EG_IDL_FILE environment variable.
    eg::init::with_options(&init_ops).expect("Evergreen init");

    // Setup logging with the gateway config
    let gateway_conf = conf::config().gateway().expect("Gateway config Required");

    eg::osrf::logging::Logger::new(gateway_conf.logging())
        .expect("Creating logger")
        .init()
        .expect("Logger Init");

    let stream = GatewayStream::new(&address, port).expect("Build stream");
    let mut server = mptc::Server::new(Box::new(stream));

    if let Ok(n) = env::var("EG_HTTP_GATEWAY_MAX_WORKERS") {
        server.set_max_workers(n.parse::<usize>().expect("Invalid max-workers"));
    }

    if let Ok(n) = env::var("EG_HTTP_GATEWAY_MIN_WORKERS") {
        server.set_min_workers(n.parse::<usize>().expect("Invalid min-workers"));
    }

    if let Ok(n) = env::var("EG_HTTP_GATEWAY_MAX_REQUESTS") {
        server.set_max_worker_requests(n.parse::<usize>().expect("Invalid max-requests"));
    }

    server.run();
}

#[cfg(test)]
mod tests {
    use super::{request_locale, use_locale};
    use evergreen::osrf::message::{
        thread_locale, Message, MessageType, MethodCall, Payload, TransportMessage,
    };

    /// The locale a request sent now would carry.
    fn sent_locale() -> String {
        let method = MethodCall::new("open-ils.actor.org_tree.retrieve", vec![]);
        let msg = Message::new(MessageType::Request, 1, Payload::Method(method));
        let tm = TransportMessage::with_body("to", "from", "thread", msg);
        let json = tm.to_json_value().unwrap().to_string();
        let at = json.find("\"locale\":\"").expect("a locale") + "\"locale\":\"".len();
        json[at..].split('"').next().unwrap().to_string()
    }

    #[test]
    fn each_request_goes_out_in_its_own_locale_or_the_default() {
        use_locale(Some("fr-CA"));
        assert_eq!(sent_locale(), "fr-CA");
        assert_eq!(thread_locale(), "fr-CA");

        // Not the previous request's.
        use_locale(None);
        assert_eq!(sent_locale(), "en-US");

        use_locale(Some("fr-CA"));
        use_locale(Some("not;a locale"));
        assert_eq!(sent_locale(), "en-US");
    }

    #[test]
    fn the_locale_param_comes_first_then_the_headers() {
        let lc = |p, o, a| request_locale(p, o, a);
        assert_eq!(
            lc(Some("fr-CA"), Some("es-US"), Some("en-US")),
            Some("fr-CA".into())
        );
        assert_eq!(lc(None, Some("es-US"), Some("en-US")), Some("es-US".into()));
        assert_eq!(lc(None, None, Some("en-US")), Some("en-US".into()));
        assert_eq!(lc(None, None, None), None);
    }

    #[test]
    fn a_list_gives_its_first_tag_without_parameters() {
        let accept = |a| request_locale(None, None, Some(a));
        assert_eq!(accept("fr-CA, en-US;q=0.5"), Some("fr-CA".into()));
        assert_eq!(accept("fr-CA;q=0.9, en-US"), Some("fr-CA".into()));
        assert_eq!(accept(" es-US ,fr"), Some("es-US".into()));
        assert_eq!(accept(""), None);
        assert_eq!(accept(" ;q=1"), None);
    }
}
