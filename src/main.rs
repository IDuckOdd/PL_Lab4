use clap::{Parser, Subcommand};
use colored::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast,
};

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Server {
        #[arg(short, long, default_value_t = 8080)]
        port: u16,
    },
    Client {
        address: String,
        username: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server { port } => run_server(port).await,
        Commands::Client { address, username } => run_client(address, username).await,
    }
}

async fn run_server(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    println!("Сервер запущен на порту: {}", port);

    let (tx, _rx) = broadcast::channel(100);

    loop {
        let (mut socket, addr) = listener.accept().await?;
        println!("Новое подключение: {}", addr);

        let tx = tx.clone();
        let mut rx = tx.subscribe();

        tokio::spawn(async move {
            let (reader, mut writer) = socket.split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();

            loop {
                tokio::select! {
                    result = reader.read_line(&mut line) => {
                        if result.unwrap_or(0) == 0 {
                            break;
                        }
                        let _ = tx.send((addr, line.clone()));
                        line.clear();
                    }
                    result = rx.recv() => {
                        if let Ok((msg_addr, msg_content)) = result {
                             if msg_addr != addr {
                                 if writer.write_all(msg_content.as_bytes()).await.is_err() {
                                     break;
                                 }
                             }
                        }
                    }
                }
            }
            println!("Клиент отключился: {}", addr);
        });
    }
}

async fn run_client(address: String, username: String) -> Result<(), Box<dyn std::error::Error>> {
    let mut socket = TcpStream::connect(&address).await?;
    println!("Подключено к {} под именем {}", address, username.green());

    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);

    let mut stdin = BufReader::new(tokio::io::stdin());
    
    let join_msg = format!("{} вошел в чат\n", username);
    writer.write_all(join_msg.as_bytes()).await?;

    let mut line_buffer = String::new();
    let mut server_buffer = String::new();

    loop {
        tokio::select! {
            _ = stdin.read_line(&mut line_buffer) => {
                if line_buffer.trim().is_empty() {
                    line_buffer.clear();
                    continue;
                }
                
                let msg = format!("{}: {}", username, line_buffer);
                writer.write_all(msg.as_bytes()).await?;
                
                print!("(Вы) {}", msg); 
                
                line_buffer.clear();
            }
            result = reader.read_line(&mut server_buffer) => {
                if result.unwrap_or(0) == 0 {
                    println!("Сервер закрыл соединение.");
                    break;
                }
                
                let mention_tag = format!("@{}", username);
                
                if server_buffer.contains(&mention_tag) {
                    print!("{}", server_buffer.on_yellow().black().bold());
                } else {
                    print!("{}", server_buffer);
                }
                
                server_buffer.clear();
            }
        }
    }

    Ok(())
}
