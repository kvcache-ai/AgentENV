//! Time series and observations for one dashboard session.
use super::*;
use std::collections::{BTreeMap, HashMap};

pub(super) const WINDOW: i64 = 900;
pub(super) const GAP: i64 = 45;
pub(super) fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(super) type Usage = [Option<f64>; 3];
pub(super) type History = BTreeMap<i64, Usage>;

fn ratio(used: f64, total: f64) -> Option<f64> {
    (total > 0. && used >= 0.).then_some(100. * used / total)
}

fn fraction(m: &Value, used: &str, total: &str) -> Option<f64> {
    ratio(m[used].as_f64()?, m[total].as_f64()?)
}

pub(super) fn sample(history: &mut History, m: &Value, at: i64) {
    let t = m["timestampUnix"].as_i64().unwrap_or(at);
    if (at - WINDOW..=at).contains(&t) && m.is_object() {
        history.insert(
            t,
            [
                m["cpuUsedPct"].as_f64(),
                fraction(m, "memUsed", "memTotal"),
                fraction(m, "diskUsed", "diskTotal"),
            ],
        );
    }
}

#[derive(Default)]
pub(super) struct Capacity {
    pub used: f64,
    pub total: f64,
    pub reporters: usize,
}

impl Capacity {
    fn add(&mut self, used: Option<f64>, total: Option<f64>) {
        if let (Some(u), Some(t)) = (used, total)
            && t > 0.
            && u >= 0.
        {
            self.used += u;
            self.total += t;
            self.reporters += 1;
        }
    }
    pub fn pct(&self) -> Option<f64> {
        ratio(self.used, self.total)
    }
}

#[derive(Default)]
pub(super) struct Cluster {
    pub ready: usize,
    pub cpu: Capacity,
    pub ram: Capacity,
    pub disk: Capacity,
    pub alerts: Vec<(String, String)>,
}
impl Cluster {
    pub fn usage(&self) -> Usage {
        [self.cpu.pct(), self.ram.pct(), self.disk.pct()]
    }
    pub fn from_nodes(rows: &[Value]) -> Self {
        let mut c = Self::default();
        for row in rows {
            let key = id(Page::Nodes, row);
            if row["status"] == "ready" {
                c.ready += 1;
            } else {
                c.alerts.push((
                    key.into(),
                    format!("Node status · {}", text(&row["status"])),
                ));
            }
            if !matches!(row["status"].as_str(), Some("ready" | "draining")) {
                continue;
            }
            let m = &row["metrics"];
            let cores = m["cpuCount"].as_f64();
            let pct = m["cpuPercent"].as_f64();
            c.cpu.add(cores.zip(pct).map(|(n, p)| n * p / 100.), cores);
            c.ram.add(
                m["memoryUsedBytes"].as_f64(),
                m["memoryTotalBytes"].as_f64(),
            );
            for (name, value) in [
                ("CPU", pct),
                ("Memory", fraction(m, "memoryUsedBytes", "memoryTotalBytes")),
                ("CPU allocated", fraction(m, "allocatedCPU", "cpuCount")),
                (
                    "Memory allocated",
                    fraction(m, "allocatedMemoryBytes", "memoryTotalBytes"),
                ),
            ] {
                if let Some(n) = value
                    && n >= 90.
                {
                    c.alerts.push((key.into(), format!("{name} · {n:.0}%")));
                }
            }
            if cores.is_none_or(|n| n <= 0.)
                || pct.is_none()
                || fraction(m, "memoryUsedBytes", "memoryTotalBytes").is_none()
            {
                c.alerts
                    .push((key.into(), "Incomplete capacity data".into()));
            }
            let mut seen = HashSet::new();
            for disk in m["disks"].as_array().into_iter().flatten() {
                if let Some(device) = disk["device"].as_str().filter(|v| !v.is_empty())
                    && !seen.insert(device)
                {
                    continue;
                }
                c.disk
                    .add(disk["usedBytes"].as_f64(), disk["totalBytes"].as_f64());
                if let Some(n) = fraction(disk, "usedBytes", "totalBytes")
                    && n >= 90.
                {
                    c.alerts.push((
                        key.into(),
                        format!("Disk {} · {n:.0}%", text(&disk["mountPoint"])),
                    ));
                }
            }
        }
        c
    }
}

#[derive(Default)]
pub(super) struct Monitor {
    pub cluster: Cluster,
    pub history: History,
    pub nodes_at: Option<i64>,
    pub sandboxes_at: Option<i64>,
    pub unreachable: usize,
    pub deadlines: Vec<(String, i64)>,
    pub guests: HashMap<String, History>,
    states: HashMap<String, String>,
    pub events: VecDeque<(i64, String, String)>,
    counters: HashMap<String, (String, u64, u64)>,
    creates: VecDeque<(i64, u64, u64)>,
    pub actions: VecDeque<(i64, i64, bool)>,
    pub started_ms: i64,
}
impl Monitor {
    pub fn event(&mut self, at: i64, key: &str, description: String) {
        self.events.push_front((at, key.into(), description));
        self.events.truncate(512);
    }
    pub fn record(&mut self, req: &Request, result: &Result<Reply, String>) {
        let at = now();
        let elapsed = (chrono::Utc::now().timestamp_millis() - self.started_ms).max(0);
        self.actions.retain(|(t, ..)| *t >= at - WINDOW);
        self.actions.push_front((at, elapsed, result.is_err()));
        self.actions.truncate(4096);
        let (id, action) = match req {
            Request::Timeout(id, _) => (id, "Set timeout"),
            Request::Pause(id) => (id, "Pause"),
            Request::Resume(id) => (id, "Resume"),
            Request::Capture(id, _) => (id, "Snapshot"),
            Request::Delete(Page::Sandboxes, id) => (id, "Delete"),
            Request::Start { .. } => match result.as_ref().ok().and_then(|r| r.created_id.as_ref())
            {
                Some(id) => (id, "Create"),
                None => return,
            },
            _ => return,
        };
        let outcome = if result.is_ok() {
            "completed"
        } else {
            "failed"
        };
        self.event(at, id, format!("{action} {outcome} · {elapsed} ms"));
    }
    pub fn creation_totals(&self, at: i64) -> (u64, u64) {
        self.creates
            .iter()
            .filter(|(t, ..)| *t >= at - WINDOW)
            .fold((0, 0), |(ok, err), (_, a, b)| (ok + a, err + b))
    }
    pub fn nodes(&mut self, rows: &[Value], at: i64) {
        let continuous = self.nodes_at.is_some_and(|t| (0..=GAP).contains(&(at - t)));
        self.nodes_at = Some(at);
        self.cluster = Cluster::from_nodes(rows);
        self.history.retain(|t, _| *t >= at - WINDOW);
        self.history.insert(at, self.cluster.usage());
        let mut next = HashMap::new();
        let (mut ok, mut err) = (0, 0);
        for row in rows {
            let key = id(Page::Nodes, row);
            let instance = text(&row["serviceInstanceID"]);
            let (Some(a), Some(b)) = (row["createSuccesses"].as_u64(), row["createFails"].as_u64())
            else {
                continue;
            };
            // Node counters are cumulative. A restart establishes a new baseline.
            if continuous
                && let Some((old, x, y)) = self.counters.get(key)
                && old == &instance
                && a >= *x
                && b >= *y
            {
                ok += a - x;
                err += b - y;
            }
            next.insert(key.into(), (instance, a, b));
        }
        self.counters = next;
        self.creates.retain(|(t, ..)| *t >= at - WINDOW);
        if ok + err > 0 {
            self.creates.push_back((at, ok, err));
        }
    }
    pub fn sandboxes(&mut self, reply: &Reply, at: i64) {
        self.sandboxes_at = Some(at);
        self.unreachable = reply.unreachable;
        self.deadlines.clear();
        self.guests.retain(|_, h| {
            h.retain(|t, _| *t >= at - WINDOW);
            !h.is_empty()
        });
        self.states.retain(|id, _| self.guests.contains_key(id));
        for row in &reply.rows {
            let key = id(Page::Sandboxes, row);
            let state = text(&row["state"]);
            if state == "running"
                && let Some(end) = inventory::deadline(row)
            {
                self.deadlines.push((key.into(), end));
            }
            match self.states.insert(key.into(), state.clone()) {
                Some(old) if old != state => {
                    self.event(at, key, format!("State changed · {old} → {state}"))
                }
                None => self.event(at, key, format!("First observed · {state}")),
                _ => {}
            }
            let history = self.guests.entry(key.into()).or_default();
            if row["metrics"].is_object() {
                sample(history, &row["metrics"], at)
            } else {
                history.insert(at, [None; 3]);
            }
        }
        self.deadlines.sort_by_key(|(_, end)| *end);
    }
}

#[cfg(test)]
mod tests {
    use super::{Cluster, History, Monitor, Reply, sample};
    use serde_json::json;
    #[test]
    fn weighted_utilization_counts_disks_once_and_skips_unhealthy_nodes() {
        let rows = [
            json!({"id":"a","status":"ready","metrics":{"cpuCount":2,"cpuPercent":100,"memoryUsedBytes":6,"memoryTotalBytes":10,"disks":[{"device":"a","usedBytes":91,"totalBytes":100},{"device":"a","usedBytes":91,"totalBytes":100}]}}),
            json!({"id":"b","status":"ready","metrics":{"cpuCount":8,"cpuPercent":25,"memoryUsedBytes":4,"memoryTotalBytes":40}}),
            json!({"id":"c","status":"unhealthy","metrics":{"cpuCount":10,"cpuPercent":100}}),
        ];
        let cluster = Cluster::from_nodes(&rows);
        assert_eq!(cluster.usage(), [Some(40.), Some(20.), Some(91.)]);
        assert_eq!(cluster.disk.total, 100.);
        assert_eq!(cluster.alerts.len(), 3);
        assert_eq!(cluster.ready, 2);
        assert_eq!(Cluster::default().usage(), [None; 3]);
    }
    #[test]
    fn creation_counters_ignore_restarts_and_gaps_and_roll_off() {
        let mut m = Monitor::default();
        let mut read = |id: &str, n: u64, t: i64| {
            m.nodes(
                &[json!({"id":"n","serviceInstanceID":id,"createSuccesses":n,"createFails":n/2})],
                t,
            );
            m.creation_totals(t)
        };
        assert_eq!(read("a", 10, 1000), (0, 0));
        assert_eq!(read("a", 14, 1015), (4, 2));
        assert_eq!(read("a", 2, 1030), (4, 2));
        assert_eq!(read("b", 200, 1045), (4, 2));
        assert_eq!(read("b", 230, 1120), (4, 2));
        assert_eq!(read("b", 260, 2000), (0, 0));
        assert_eq!(m.history.len(), 2);
    }
    #[test]
    fn history_uses_source_timestamps_and_missing_data_is_not_zero() {
        let mut h = History::new();
        let metric = json!({"timestampUnix":500,"cpuUsedPct":0,"memUsed":10,"memTotal":0,"diskUsed":100,"diskTotal":200});
        sample(&mut h, &metric, 1401);
        assert!(h.is_empty());
        sample(&mut h, &metric, 510);
        sample(&mut h, &metric, 520);
        assert_eq!(h.len(), 1);
        assert_eq!(h[&500], [Some(0.), None, Some(50.)]);
    }
    #[test]
    fn observations_follow_guest_ids_and_partial_results_do_not_imply_deletion() {
        let mut m = Monitor::default();
        let mut reply = Reply {
            rows: vec![
                json!({"sandboxID":"a","state":"paused"}),
                json!({"sandboxID":"b","state":"running"}),
            ],
            ..Default::default()
        };
        m.sandboxes(&reply, 1000);
        m.sandboxes(
            &Reply {
                unreachable: 1,
                ..Default::default()
            },
            1015,
        );
        reply.rows.reverse();
        reply.rows[1]["state"] = json!("running");
        m.sandboxes(&reply, 1030);
        assert_eq!(m.events.len(), 3);
        assert_eq!(m.events.front().unwrap().1, "a");
        assert!(m.events.front().unwrap().2.contains("paused → running"));
        m.sandboxes(&Reply::default(), 2000);
        assert!(m.guests.is_empty());
    }
}
