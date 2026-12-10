use clap::Parser;
use rdkafka::config::{ClientConfig};
use rdkafka::consumer::StreamConsumer;
use rdkafka::consumer::{Consumer};
use rdkafka::message::{Message};
use tokio;
use tokio::signal::unix::{signal, SignalKind};
use std::fmt::{Display, Formatter};

#[derive(Parser)]
struct Cli {
    #[arg(short)]
    broker: String,

    #[arg(short)]
    group_id: String,

    #[arg(short)]
    topic: String,
}

struct DisplayMessage{
    payload: String,
    topic: String,
    partition: i32,
    offset: i64,
    timestamp: rdkafka::Timestamp
}

impl Display for DisplayMessage {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "payload: {}, topic: {}, partition: {}, offset: {}, timestamp: {:?}", self.payload, self.topic, self.partition, self.offset, self.timestamp)
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    println!("broker: {}, group_id: {}, topic: {}", cli.broker, cli.group_id, cli.topic);

    let mut config = ClientConfig::new();

    (config)
        .set("group.id", &cli.group_id)
        .set("bootstrap.servers", &cli.broker)
        .set("enable.auto.commit", "false")
    ;

    let consumer : StreamConsumer = config
        .create()
        .expect("consumer creation failed")
    ;

    consumer
        .subscribe(&[cli.topic.as_str()])
        .expect("can't subscribe to consumer");

    let mut term = signal(SignalKind::terminate()).expect("sigterm handler");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("SIGINT");
                break;
            },
            _ = term.recv() => {
                print!("SIGTERM");
                break;
            },
            msg = consumer.recv() => {
                match msg {
                    Err(e) => println!("Kafka error: {}", e),
                    Ok(m) => {
                        let payload = match m.payload_view::<str>(){
                            None => "",
                            Some(Ok(s)) => s,
                            Some(Err(e)) => &e.to_string()
                        };

                        let message = DisplayMessage { payload: String::from(payload), topic: String::from(m.topic()), partition: m.partition(), offset: m.offset(), timestamp: m.timestamp()};
                        println!("Message: {}", message);
                    }
                }
            }
        }
    }
}
