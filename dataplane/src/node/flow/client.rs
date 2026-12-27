use std::io::{self, ErrorKind};
use std::time::Duration;

use nextmini_messages::{Flow, FlowLen};
use nextmini_tcp::Endpoint;
use tracing::info;

use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, FlowIdExt};

pub(super) struct Client {
    flow: Flow,
    reporter: FlowStatsReporterHandle,
    started: Option<Duration>,
    sent: usize,
}

impl Client {
    pub fn new(flow: Flow, reporter: FlowStatsReporterHandle) -> Self {
        Self {
            flow,
            reporter,
            started: None,
            sent: 0,
        }
    }

    pub fn configure(&self, id: FlowId, processors: &ProcessorHandle) {
        if let Some(weight) = self.flow.flow_spec.flow_weight {
            processors.set_flow_weight(id.reverse(), weight);
        }
        if let Some(route) = self.flow.route_id {
            processors.pin_route_for_flow(id.reverse(), route);
        }
    }

    pub fn write(
        &mut self,
        id: FlowId,
        tcp: &mut Endpoint,
        now: Duration,
    ) -> io::Result<Option<Duration>> {
        static DATA: [u8; 65536] = [0xaa; 65536];
        let start = *self.started.get_or_insert_with(|| {
            if let Some(controller_id) = self.flow.controller_id {
                self.reporter.report_user_flow_start(id, controller_id);
                info!(
                    node_id = self.flow.src_node_id,
                    flow_id = id,
                    "Reported start of user-space flow {controller_id}"
                );
            }
            now
        });
        let (size, end) = match self.flow.flow_spec.flow_len {
            FlowLen::Bytes(n) => (n, Duration::MAX),
            FlowLen::Duration(secs) => {
                let length =
                    Duration::try_from_secs_f64(secs).map_err(|_| ErrorKind::InvalidInput)?;
                (usize::MAX, start.saturating_add(length))
            }
        };
        if now >= end {
            tcp.close(now);
            return Ok(None);
        }

        // A one-millisecond budget avoids a wake for every byte. When the
        // socket fills, only an ACK can free space, even if credit remains.
        let rate = self.flow.flow_spec.flow_rate;
        if rate == Some(0) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let credit = rate.map_or(usize::MAX, |r| {
            (((now - start).as_secs_f64() + 0.001) * r as f64).ceil() as usize
        });
        let count = size.min(credit).saturating_sub(self.sent).min(DATA.len());
        self.sent += tcp.write(&DATA[..count]);
        if self.sent == size {
            tcp.close(now);
            return Ok(None);
        }
        if let Some(rate) = rate
            && self.sent == credit
        {
            let next = start + Duration::from_secs_f64(self.sent as f64 / rate as f64);
            return Ok(Some(end.min(next)));
        }
        Ok(Some(end))
    }

    pub fn finish(self, id: FlowId) {
        self.reporter
            .report_flow_finished(id, self.flow.controller_id);
        info!(
            node_id = self.flow.src_node_id,
            flow_id = id,
            sent = self.sent,
            "The user-space TCP flow from node {} to node {} has finished. The client is closing.",
            self.flow.src_node_id,
            self.flow.dst_node_id
        );
    }
}
