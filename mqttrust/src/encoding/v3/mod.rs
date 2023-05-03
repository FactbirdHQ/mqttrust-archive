pub mod connect;
pub mod decoder;
pub mod encoder;
pub mod packet;
pub mod publish;
pub mod subscribe;
pub mod utils;

pub use {
    connect::{Connack, Connect, ConnectReturnCode, LastWill, Protocol},
    decoder::decode_slice,
    encoder::encode_slice,
    packet::{Packet, PacketType},
    publish::Publish,
    subscribe::{Suback, Subscribe, SubscribeReturnCodes, SubscribeTopic, Unsubscribe},
    utils::{Error, Pid, QoS, QosPid},
};



#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum Ack {
    /// Incoming puback from the broker
    Puback(Pid),
    // TODO:
    // Suback(Suback),
    /// Incoming suback from the broker
    Suback(Pid),
    /// Incoming unsuback from the broker
    Unsuback(Pid),
}