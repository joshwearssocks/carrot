use carrot_udp::UdpTransport;
use std::net::SocketAddr;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let peer: SocketAddr = std::env::args().nth(1).unwrap().parse()?;
    let transport =
        UdpTransport::bind_unicast(peer, 45678, 1400, true).map_err(|e| format!("{e:?}"))?;
    println!("bound+connected, recv only");
    transport
        .set_read_timeout(Some(Duration::from_millis(700)))
        .unwrap();
    let mut wire = [0u8; 2048];
    for i in 0..5 {
        match transport.receive_datagram(&mut wire) {
            Ok(Some(d)) => println!("recv {i}: {} bytes", d.bytes.len()),
            Ok(None) => println!("recv {i}: timeout-clean"),
            Err(error) => println!("recv {i}: ERR {error:?}"),
        }
    }
    println!("done, still alive");
    Ok(())
}
