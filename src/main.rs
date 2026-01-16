use clap::{Parser, Subcommand};
use colored::{Color, Colorize};
use rand::seq::SliceRandom;
use rand::thread_rng;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{self, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};

#[derive(Parser, Debug)]
#[command(name = "tcp_chat", version, about = "TCP chat: server + client in one binary")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    Server {
        #[arg(long, default_value = "0.0.0.0:9000")]
        listen: String,
    },
    Client {
        #[arg(long)]
        addr: String,
        #[arg(long)]
        name: String,
    },
}

type Tx = mpsc::UnboundedSender<Vec<u8>>;
type Rx = mpsc::UnboundedReceiver<Vec<u8>>;

#[derive(Default)]
struct ServerState {
    clients: HashMap<u64, Tx>,
    id_to_name: HashMap<u64, String>,
    name_to_color: HashMap<String, u8>,
}

const PALETTE: &[Color] = &[
    Color::Cyan,
    Color::Green,
    Color::Magenta,
    Color::Blue,
    Color::BrightCyan,
    Color::BrightGreen,
    Color::BrightMagenta,
    Color::BrightBlue,
    Color::Yellow,
    Color::BrightYellow,
];

#[tokio::main]
async fn main() -> io::Result<()> {
    let cli = Cli::parse();

    match cli.cmd {
        Command::Server { listen } => run_server(&listen).await,
        Command::Client { addr, name } => run_client(&addr, &name).await,
    }
}

async fn run_server(listen: &str) -> io::Result<()> {
    let listener = TcpListener::bind(listen).await?;
    println!(
        "{} {}",
        "Server listening on".green().bold(),
        listen.cyan().bold()
    );

    let state: Arc<Mutex<ServerState>> = Arc::new(Mutex::new(ServerState::default()));
    let next_id: Arc<Mutex<u64>> = Arc::new(Mutex::new(1));

    loop {
        let (socket, addr) = listener.accept().await?;
        let state = Arc::clone(&state);
        let next_id = Arc::clone(&next_id);

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, addr, state, next_id).await {
                eprintln!("{} {e}", "Client handler error:".red());
            }
        });
    }
}

async fn handle_client(
    socket: TcpStream,
    addr: SocketAddr,
    state: Arc<Mutex<ServerState>>,
    next_id: Arc<Mutex<u64>>,
) -> io::Result<()> {
    let id = {
        let mut guard = next_id.lock().await;
        let id = *guard;
        *guard += 1;
        id
    };

    let (tx, mut rx): (Tx, Rx) = mpsc::unbounded_channel();

    {
        let mut st = state.lock().await;
        st.clients.insert(id, tx);
    }

    println!(
        "{} {} {}",
        "Client connected:".yellow().bold(),
        addr.to_string().cyan(),
        format!("#{}", id).dimmed()
    );

    let (mut reader, mut writer) = socket.into_split();

    let write_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if writer.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    let username = match read_frame(&mut reader).await? {
        Some(payload) => parse_hello(&payload).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "Expected HELLO|username")
        })?,
        None => {
            cleanup_client(id, addr, &state, &write_task).await;
            return Ok(());
        }
    };

    let color_idx = {
        let mut st = state.lock().await;

        st.id_to_name.insert(id, username.clone());

        if let Some(&idx) = st.name_to_color.get(&username) {
            idx
        } else {
            let mut rng = thread_rng();
            let idx = (0..PALETTE.len() as u8)
                .collect::<Vec<u8>>()
                .choose(&mut rng)
                .copied()
                .unwrap_or(0);

            st.name_to_color.insert(username.clone(), idx);
            idx
        }
    };

    let sys = format!("SYS|{} joined", username);
    broadcast(&state, sys.as_bytes()).await;

    let read_result = loop {
        match read_frame(&mut reader).await {
            Ok(Some(payload)) => {
                if let Some(text) = parse_msg(&payload) {
                    let out = format!("MSG|{}|{}|{}", username, color_idx, text);
                    broadcast(&state, out.as_bytes()).await;
                }
            }
            Ok(None) => break Ok(()),
            Err(e) => {
                if is_normal_disconnect(&e) {
                    break Ok(());
                }
                break Err(e);
            }
        }
    };

    fn is_normal_disconnect(e: &io::Error) -> bool {
    use io::ErrorKind;

        match e.kind() {
            ErrorKind::UnexpectedEof => true,
            ErrorKind::ConnectionReset => true,
            ErrorKind::ConnectionAborted => true,
            ErrorKind::BrokenPipe => true,
            _ => {
                e.raw_os_error() == Some(10054)
            }
        }
    }



    {
        let mut st = state.lock().await;
        st.clients.remove(&id);

        if let Some(name) = st.id_to_name.remove(&id) {
            let sys = format!("SYS|{} left", name);
            drop(st);
            broadcast(&state, sys.as_bytes()).await;
        }
    }

    println!(
        "{} {} {}",
        "Client disconnected:".yellow().bold(),
        addr.to_string().cyan(),
        format!("#{}", id).dimmed()
    );

    write_task.abort();
    read_result
}

async fn cleanup_client(
    id: u64,
    addr: SocketAddr,
    state: &Arc<Mutex<ServerState>>,
    write_task: &tokio::task::JoinHandle<()>,
) {
    {
        let mut st = state.lock().await;
        st.clients.remove(&id);
        st.id_to_name.remove(&id);
    }
    println!(
        "{} {} {}",
        "Client disconnected:".yellow().bold(),
        addr.to_string().cyan(),
        format!("#{}", id).dimmed()
    );
    write_task.abort();
}

async fn broadcast(state: &Arc<Mutex<ServerState>>, payload: &[u8]) {
    let mut frame = Vec::with_capacity(4 + payload.len());
    let len = payload.len() as u32;
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);

    let st = state.lock().await;
    for (_id, tx) in st.clients.iter() {
        let _ = tx.send(frame.clone());
    }
}

async fn read_frame<R: AsyncReadExt + Unpin>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid frame length: {len}"),
        ));
    }

    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(Some(buf))
}

async fn write_frame<W: AsyncWriteExt + Unpin>(writer: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = payload.len() as u32;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

fn parse_hello(payload: &[u8]) -> Option<String> {
    let s = String::from_utf8_lossy(payload);
    let mut parts = s.splitn(2, '|');
    let cmd = parts.next()?;
    let name = parts.next()?.trim();
    if cmd == "HELLO" && !name.is_empty() {
        Some(name.to_string())
    } else {
        None
    }
}

fn parse_msg(payload: &[u8]) -> Option<String> {
    let s = String::from_utf8_lossy(payload);
    let mut parts = s.splitn(2, '|');
    let cmd = parts.next()?;
    let text = parts.next()?.trim_end();
    if cmd == "MSG" && !text.is_empty() {
        Some(text.to_string())
    } else {
        None
    }
}

async fn run_client(addr: &str, name: &str) -> io::Result<()> {
    let stream = TcpStream::connect(addr).await?;

    println!(
        "{} {} {} {}",
        "Connected to".green().bold(),
        addr.cyan().bold(),
        "as".green().bold(),
        name.yellow().bold()
    );
    println!("{}", "Type messages and press Enter. Ctrl+C to exit.".dimmed());

    let (mut net_reader, mut net_writer) = stream.into_split();

    let hello = format!("HELLO|{}", name);
    write_frame(&mut net_writer, hello.as_bytes()).await?;

    let my_mention = format!("@{}", name);

    let sender_task = tokio::spawn(async move {
        let stdin = io::stdin();
        let mut lines = BufReader::new(stdin).lines();

        while let Ok(Some(line)) = lines.next_line().await {
            let line = line.trim_end().to_string();
            if line.is_empty() {
                continue;
            }

            let msg = format!("MSG|{line}");
            if let Err(e) = write_frame(&mut net_writer, msg.as_bytes()).await {
                eprintln!("{} {e}", "Send error:".red());
                break;
            }
        }
    });

    let receiver_task = tokio::spawn(async move {
        loop {
            match read_frame(&mut net_reader).await {
                Ok(Some(payload)) => {
                    let s = String::from_utf8_lossy(&payload);
                    print_incoming(&s, &my_mention);
                }
                Ok(None) => {
                    println!("{}", "Server closed connection.".red());
                    break;
                }
                Err(e) => {
                    eprintln!("{} {e}", "Receive error:".red());
                    break;
                }
            }
        }
    });

    tokio::select! {
        _ = sender_task => {},
        _ = receiver_task => {},
    }

    Ok(())
}

fn print_incoming(frame_text: &str, my_mention: &str) {
    let mut parts = frame_text.split('|');
    let kind = parts.next().unwrap_or("");

    match kind {
        "SYS" => {
            let text = parts.next().unwrap_or("").trim_end();
            if !text.is_empty() {
                println!("{}", format!("* {text}").dimmed());
            }
        }
        "MSG" => {
            let username = parts.next().unwrap_or("").trim();
            let color_idx_str = parts.next().unwrap_or("0").trim();
            let text = parts.next().unwrap_or("").trim_end();

            let color_idx: usize = color_idx_str.parse::<usize>().unwrap_or(0) % PALETTE.len();
            let name_colored = username.color(PALETTE[color_idx]).bold();

            if text.contains(my_mention) {
                println!("{}: {}", name_colored, text.bright_yellow().bold());
            } else {
                println!("{}: {}", name_colored, text);
            }
        }
        _ => {
            println!("{}", frame_text.trim_end());
        }
    }
}
