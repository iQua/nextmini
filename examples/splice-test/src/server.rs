use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

fn main() -> std::io::Result<()> {
    // listens on all interfaces on port 8080
    let listener = TcpListener::bind("0.0.0.0:8080")?;
    println!("Server listening on port 8080.");

    // accepts connections and process them serially
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("New connection from: {}.", stream.peer_addr()?);
                // handles each connection in a new thread
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream) {
                        eprintln!("Error handling client: {}.", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Connection failed: {}.", e);
            }
        }
    }

    Ok(())
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    // sets read timeout to prevent blocking indefinitely
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    let mut buffer = [0u8; 655350];
    let mut first_packet_received = false;

    let mut total_received = 0u64;
    let mut last_received = 0u64;
    let mut last_time = Instant::now();

    // main loop to receive data packets
    loop {
        match stream.read(&mut buffer) {
            Ok(n) if n > 0 => {
                total_received += n as u64;

                if !first_packet_received {
                    println!("First packet has been received. Starting throughput measurement...");
                    first_packet_received = true;
                }
            }
            Ok(0) => {
                println!("Connection closed by client");
                break;
            }
            Ok(_) => {}
            // nothing arrived for a second, which the rate below shows
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => {
                eprintln!("Error reading from client: {}.", e);
                break;
            }
        }

        // logs every second
        let elapsed = last_time.elapsed().as_secs_f64();
        if elapsed >= 1.0 {
            println!(
                "Throughput: {:.2} Gbps, Total received: {:.2} GB.",
                (total_received - last_received) as f64 * 8.0 / (elapsed * 1e9),
                total_received as f64 / 1e9
            );
            last_received = total_received;
            last_time = Instant::now();
        }
    }

    Ok(())
}
