#![cfg_attr(not(test), no_std)]
#![allow(incomplete_features)]
#![feature(type_alias_impl_trait)]
#![feature(async_fn_in_trait, impl_trait_projections)]

// This mod MUST go first, so that the others see its macros.
pub(crate) mod fmt;

pub mod encoding;

pub use encoding::v3::{
    subscribe::SubscribeTopic, utils::QoS, Packet, Publish, Subscribe, Unsubscribe,
};
use encoding::v3::{Ack, Pid};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MqttError {
    /// Queue full, cannot send/receive more packets
    Full,
    /// RefCell borrow fault
    Borrow,
    /// Needed resource is unavailable
    Unavailable,
    UnexpectedResponse,
}

pub trait Mqtt {
    fn client_id(&self) -> &str;

    fn send(&self, packet: Packet<'_>) -> Result<(), MqttError>;

    fn publish(&self, topic_name: &str, payload: &[u8], qos: QoS) -> Result<(), MqttError> {
        let packet = Packet::Publish(Publish {
            dup: false,
            qos,
            pid: None,
            retain: false,
            topic_name,
            payload,
        });

        self.send(packet)
    }

    fn subscribe(&self, topics: &[SubscribeTopic<'_>]) -> Result<(), MqttError> {
        let packet = Packet::Subscribe(Subscribe::new(topics));
        self.send(packet)
    }

    fn unsubscribe(&self, topics: &[&str]) -> Result<(), MqttError> {
        let packet = Packet::Unsubscribe(Unsubscribe::new(topics));
        self.send(packet)
    }
}

pub trait AsyncMqtt {
    fn client_id(&self) -> &str;

    async fn send(&self, packet: Packet<'_>) -> Result<Ack, MqttError>;

    /// Convenience method to construct & send a `Publish` packet.
    /// This method defaults to:
    /// ```
    /// - dup: false
    /// - retain: false
    /// ```
    ///
    /// If this is not desired, the [`send`] method can be used directly instead.
    async fn publish(&self, topic_name: &str, payload: &[u8], qos: QoS) -> Result<Pid, MqttError> {
        let packet = Packet::Publish(Publish {
            dup: false,
            qos,
            pid: None,
            retain: false,
            topic_name,
            payload,
        });

        match self.send(packet).await? {
            Ack::Puback(pid) => Ok(pid),
            _ => Err(MqttError::UnexpectedResponse),
        }
    }

    /// Convenience method to construct & send a `Subscribe` packet
    async fn subscribe(&self, topics: &[SubscribeTopic<'_>]) -> Result<Pid, MqttError> {
        let packet = Packet::Subscribe(Subscribe::new(topics));

        match self.send(packet).await? {
            Ack::Suback(ack) => Ok(ack),
            _ => Err(MqttError::UnexpectedResponse),
        }
    }

    /// Convenience method to construct & send an `Unsubscribe` packet
    async fn unsubscribe(&self, topics: &[&str]) -> Result<Pid, MqttError> {
        let packet = Packet::Unsubscribe(Unsubscribe::new(topics));
        match self.send(packet).await? {
            Ack::Unsuback(ack) => Ok(ack),
            _ => Err(MqttError::UnexpectedResponse),
        }
    }
}
