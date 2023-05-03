use core::cell::RefCell;
use core::future::poll_fn;
use core::num::NonZeroU16;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use embassy_sync::blocking_mutex::raw;
use embassy_sync::mutex::Mutex;
use embedded_io::asynch::{Read, Write};
use heapless::FnvIndexMap;
use mqttrust::encoding::v3::Pid;

use crate::state::Inflight;

pub struct Error;

// async fn main() -> Result<(), Box<dyn std::error::Error>> {
//     let socket = std::io::Cursor::new(Vec::<u8>::new());

//     let driver = MqttDriver::new(socket, Default::default());

//     let client_a = driver.client();

//     let client_b = driver.client();

//     let mut sub1 = client_a.subscribe("topic1".to_string()).await?;
//     let mut sub2 = client_a.subscribe("topic2".to_string()).await?;

//     if let Some(message) = sub1.next().await {
//         dbg!(message);
//     }

//     client_b.publish("whhat".to_string()).await?;

//     if let Some(message) = sub2.next().await {
//         dbg!(message);
//     }

//     client_b.publish("yess".to_string()).await?;

//     if let Some(message) = sub1.next().await {
//         dbg!(message);
//     }

//     client_b.publish("yadat".to_string()).await?;

//     driver.run().await;

//     Ok(())
// }


#[derive(Default)]
pub struct MqttConfig {}

#[derive(Default)]
pub struct MqttState {
    nextpid: u16,
    pub(crate) outgoing_pub: FnvIndexMap<u16, Inflight<1536>, 2>,
}

struct MqttDriver<IO: Read + Write> {
    socket: RefCell<IO>,
    config: MqttConfig,
    state: RefCell<MqttState>,
}

impl<IO: Read + Write> MqttDriver<IO> {
    pub fn new(socket: IO, config: MqttConfig) -> Self {
        Self {
            socket: RefCell::new(socket),
            config,
            state: RefCell::new(Default::default()),
        }
    }

    pub async fn run(&self) -> ! {
        poll_fn(|cx| {
        //    self.with_mut(|s, i| i.poll(cx, s));
           Poll::<()>::Pending
        })
        .await;
        unreachable!();
    }

    async fn send(&self, pkg: Packet<'_>) -> Result<Pid, Error> {
        self.socket.borrow_mut().write(pkg.as_bytes()).await.unwrap();

        let mut state = self.state.borrow_mut();
        let pid = state.nextpid;
        // Map `waker` <-> `pid`, so we know where to
        state.nextpid += 1;
        Ok(pid.try_into().unwrap())
    }

    // pub fn blocking_send(&self, pkg: Packet) -> Result<Pid, Error> {
    //     self.socket.borrow_mut().write(pkg.as_bytes()).await;

    //     let mut state = self.state.borrow_mut();
    //     let pid = state.nextpid;
    //     state.nextpid += 1;
    //     Ok(Pid(pid))
    // }

    pub fn client(&self) -> Client<'_, IO> {
        Client {
            driver: Mutex::new(self),
        }
    }
}


#[derive(Debug)]
pub enum Packet<'a> {
    Publish(&'a str),
    Subscribe(&'a str),
    Unsubscribe(&'a str),
}

impl<'a> Packet<'a> {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Publish(p) => p.as_bytes(),
            Self::Subscribe(p) => p.as_bytes(),
            Self::Unsubscribe(p) => p.as_bytes(),
        }
    }
}

struct Client<'a, IO: Read + Write> {
    driver: Mutex<raw::CriticalSectionRawMutex, &'a MqttDriver<IO>>,
}

impl<'a, IO: Read + Write> Client<'a, IO> {
    pub async fn publish(&self, msg: &str) -> Result<Pid, Error> {
        let driver = self.driver.lock().await;

        driver.send(Packet::Publish(msg)).await
    }

    pub async fn subscribe(&self, topic: &'a str) -> Result<Subscription<'a, '_, IO>, Error> {
        self.driver
            .lock()
            .await
            .send(Packet::Subscribe(topic))
            .await?;
        Ok(Subscription {
            client: self,
            topic,
            unsubscribe_on_drop: true,
        })
    }
}

struct Subscription<'a: 'b, 'b, IO: Read + Write> {
    client: &'b Client<'a, IO>,
    topic: &'b str,
    unsubscribe_on_drop: bool,
}

// impl<'a: 'b, 'b, IO: Read + Write> Drop for Subscription<'a, 'b, IO> {
//     fn drop(&mut self) {
//         if self.unsubscribe_on_drop {
//             self.client
//                 .driver
//                 .try_lock()
//                 .unwrap()
//                 .blocking_send(Packet::Unsubscribe(self.topic.clone()))
//                 .unwrap();
//         }
//     }
// }

impl<'a: 'b, 'b, IO: Read + Write> futures::Stream for Subscription<'a, 'b, IO> {
    type Item = Pid;

    // Required method
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let pid = self
            .client
            .driver
            .try_lock()
            .unwrap()
            .state
            .borrow()
            .nextpid;
        Poll::Ready(pid.try_into().ok())
    }
}
