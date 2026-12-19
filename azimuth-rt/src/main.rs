//! Select a single process role before starting any runtime.
mod bridge;
mod egress;
mod mcp;
mod router;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> Result {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(|s| s.to_str()) {
        Some("socket-bridge") => bridge::run(args.collect())?,
        Some("egress-gateway") => egress::run(args.collect())?,
        Some("mcp-stdio") => mcp::run(args.collect())?,
        Some("router") => router::run(args.collect())?,
        Some("--version") => println!("azimuth-rt {}", env!("CARGO_PKG_VERSION")),
        Some("self-check") => {
            println!("azimuth-rt 2 socket-bridge egress-gateway mcp-stdio router")
        }
        Some("--help" | "-h") => println!(
            "azimuth-rt self-check\n\
             azimuth-rt socket-bridge API_SOCKET GATEWAY_SOCKET COMMAND [ARG...]\n\
             azimuth-rt egress-gateway     (read gateway configuration on stdin)\n\
             azimuth-rt mcp-stdio --database FILE --session ID --api-url ORIGIN [OPTIONS]\n\
             azimuth-rt router --config PATH"
        ),
        _ => return Err("expected a subcommand; see azimuth-rt --help".into()),
    }
    Ok(())
}
