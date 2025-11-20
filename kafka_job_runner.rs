use crate::adapters::inputs::handlers::kafka::shared::{KafkaHandler, KafkaMessageRequest};
use crate::config::KafkaConfig;
use rdkafka::client::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::error::KafkaResult;
use rdkafka::message::Message;
use rdkafka::topic_partition_list::TopicPartitionList;
use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::thread;
use tracing::{error, info, warn};
use uuid::Uuid;

// Custom consumer context that logs rebalancing events
struct CustomContext;

impl ClientContext for CustomContext {}

impl ConsumerContext for CustomContext {
    fn pre_rebalance(&self, rebalance: &Rebalance<'_>) {
        info!("Pre rebalance: {:?}", rebalance);
    }

    fn post_rebalance(&self, rebalance: &Rebalance<'_>) {
        info!("Post rebalance: {:?}", rebalance);
    }

    fn commit_callback(&self, result: KafkaResult<()>, _offsets: &TopicPartitionList) {
        match result {
            Ok(_) => info!("Offsets committed successfully"),
            Err(e) => warn!("Error while committing offsets: {}", e),
        }
    }
}

// Type alias for the consumer with custom context
type LoggingConsumer = StreamConsumer<CustomContext>;

pub struct KafkaJobRunner {
    pub config: Arc<KafkaConfig>,
    pub topics: Vec<String>,
    pub group_id: String,
}

impl KafkaJobRunner {
    pub fn new(config: Arc<KafkaConfig>, topics: Vec<String>, group_id: String) -> Self {
        KafkaJobRunner {
            config,
            topics,
            group_id,
        }
    }

    fn create_consumer(&self) -> KafkaResult<LoggingConsumer> {
        let consumer_config = &self.config.consumer_config;

        let consumer: LoggingConsumer = ClientConfig::new()
            .set("group.id", &self.group_id)
            .set("bootstrap.servers", &self.config.brokers)
            .set(
                "enable.auto.commit",
                &consumer_config.enable_auto_commit.to_string(),
            )
            .set("auto.offset.reset", &consumer_config.auto_offset_reset)
            .set(
                "session.timeout.ms",
                &consumer_config.session_timeout_ms.to_string(),
            )
            .set(
                "max.poll.interval.ms",
                &consumer_config.max_poll_interval_ms.to_string(),
            )
            .set_log_level(RDKafkaLogLevel::Debug)
            .create_with_context(CustomContext {})?;

        Ok(consumer)
    }

    async fn start(
        config: Arc<KafkaConfig>,
        topics: Vec<String>,
        group_id: String,
        handler: impl KafkaHandler + Send + 'static,
    ) {
        let kafka_runner = KafkaJobRunner::new(config, topics.clone(), group_id);

        match kafka_runner.create_consumer() {
            Ok(consumer) => {
                // Subscribe to the topics
                let topic_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();
                if let Err(e) = consumer.subscribe(&topic_refs) {
                    error!("Failed to subscribe to topics: {}", e);
                    return;
                }

                info!("Kafka consumer subscribed to topics: {:?}", topic_refs);

                // Continuously process messages in a loop
                loop {
                    match consumer.recv().await {
                        Err(e) => {
                            error!("Kafka consumer error: {}", e);
                            // Add a small delay before retrying to avoid tight loop in case of persistent errors
                            tokio::time::sleep(tokio::time::Duration::from_millis(1000)).await;
                            continue;
                        }
                        Ok(message) => {
                            let topic = message.topic();
                            info!(
                                "Received message from topic {} at partition {} offset {}",
                                topic,
                                message.partition(),
                                message.offset()
                            );

                            if let Ok(message_request) =
                                KafkaJobRunner::convert_to_message_request(&message)
                            {
                                match handler.process_message(message_request).await {
                                    Ok(response) => {
                                        info!("Message processed successfully: {:?}", response);
                                    }
                                    Err(e) => {
                                        error!("Error processing message: {}", e);
                                    }
                                }
                            } else {
                                error!("Failed to convert Kafka message to message request");
                            }
                            // Commit the message
                            if let Err(e) = consumer.commit_message(&message, CommitMode::Async) {
                                error!("Failed to commit message: {}", e);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                error!("Failed to create Kafka consumer: {}", e);
            }
        }
    }

    pub fn start_consumer(
        self,
        handler: impl KafkaHandler + Send + 'static,
    ) -> Pin<Box<dyn Future<Output = Result<(), Box<dyn Error>>> + Send>> {
        Box::pin(async move {
            let config = self.config.clone();
            let topics = self.topics.clone();
            let group_id = self.group_id.clone();

            // Spawn a thread to run the Kafka consumer
            thread::spawn(move || {
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(KafkaJobRunner::start(config, topics, group_id, handler));
            });

            Ok(())
        })
    }

    fn convert_to_message_request(
        message: &rdkafka::message::BorrowedMessage<'_>,
    ) -> Result<KafkaMessageRequest, Box<dyn Error + Send + Sync>> {
        let message_body = if let Some(payload) = message.payload() {
            match serde_json::from_slice(payload) {
                Ok(json) => json,
                Err(_) => {
                    // If the payload is not valid JSON, create a JSON string value
                    serde_json::Value::String(String::from_utf8_lossy(payload).to_string())
                }
            }
        } else {
            serde_json::Value::Null
        };

        let message_id = Uuid::new_v4().to_string();
        let key = message
            .key()
            .map(|k| String::from_utf8_lossy(k).to_string());

        // let mut headers = Vec::new();
        // if let Some(hdrs) = message.headers() {
        //     for i in 0..hdrs.count() {
        //         let header = hdrs.get(i);
        //         if let Some(value) = header.value {
        //             headers.push(KafkaMessageHeader {
        //                 key: header.key.to_string(),
        //                 value: String::from_utf8_lossy(value).to_string(),
        //             });
        //         }
        //     }
        // }

        let timestamp = match message.timestamp() {
            rdkafka::message::Timestamp::CreateTime(ts) => ts,
            rdkafka::message::Timestamp::LogAppendTime(ts) => ts,
            _ => 0,
        };

        let message_request = KafkaMessageRequest {
            message_id,
            message_body,
            topic: message.topic().to_string(),
            partition: message.partition(),
            offset: message.offset(),
            key,
            // headers,
            timestamp,
        };

        Ok(message_request)
    }
}
