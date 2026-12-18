use super::*;
use std::cmp::Ordering;

#[derive(Default)]
pub(super) struct Inventory {
    pub visible: Vec<usize>,
    pub sort: Option<(usize, bool)>,
    pub checked: HashSet<String>,
    pub anchor: Option<String>,
    pub cursor: Option<String>,
    pub filter: &'static str,
    pub scroll: UniformListScrollHandle,
}

pub(super) fn id(page: Page, row: &Value) -> &str {
    row[page.key()].as_str().unwrap_or_default()
}

pub(super) fn name(page: Page, row: &Value) -> String {
    if page == Page::Sandboxes
        && let Some(label) = row["_displayName"].as_str()
    {
        return label.to_owned();
    }
    original_name(page, row)
}

pub(super) fn original_name(page: Page, row: &Value) -> String {
    let value = match page {
        Page::Sandboxes => row["metadata"]
            .get("name")
            .or_else(|| row.get("alias").filter(|v| v.is_string()))
            .unwrap_or(&row["templateID"]),
        Page::Templates | Page::Snapshots => {
            if row["names"].as_array().is_some_and(|a| !a.is_empty()) {
                &row["names"]
            } else {
                &row["aliases"]
            }
        }
        Page::Volumes => &row["name"],
        Page::Nodes => &row["version"],
    };
    let label = text(value);
    if label == "—" || label.is_empty() {
        id(page, row).to_owned()
    } else {
        label
    }
}

pub(super) fn deadline(row: &Value) -> Option<i64> {
    let field = if row["state"] == "paused" {
        "expiresAt"
    } else {
        "endAt"
    };
    chrono::DateTime::parse_from_rfc3339(row[field].as_str()?)
        .ok()
        .map(|t| t.timestamp())
}
pub(super) fn expiry(row: &Value) -> (String, u32) {
    let Some(at) = deadline(row) else {
        return ("—".into(), DIM);
    };
    let seconds = at - chrono::Utc::now().timestamp();
    let label = match seconds {
        ..=0 => "Due".into(),
        1..60 => "<1m".into(),
        60..3600 => format!("{}m", seconds / 60),
        3600..86400 => format!("{}h {}m", seconds / 3600, seconds % 3600 / 60),
        _ => format!("{}d {}h", seconds / 86400, seconds % 86400 / 3600),
    };
    (label, if seconds < 300 { GOLD } else { DIM })
}

fn field(page: Page, r: &Value, col: usize) -> &Value {
    let m = &r["metrics"];
    match page {
        Page::Sandboxes if col == 5 => &m["diskUsed"],
        Page::Sandboxes if col == 6 => &m["reclaimableBytes"],
        Page::Sandboxes => [
            &r["templateID"],
            &r["state"],
            &m["cpuUsedPct"],
            &m["memUsed"],
        ][col],
        Page::Templates => [
            &r["names"],
            &r["buildStatus"],
            &r["cpuCount"],
            &r["memoryMB"],
        ][col],
        Page::Snapshots => [&r["names"], &r["snapshotType"], &Value::Null, &Value::Null][col],
        Page::Volumes => [&r["name"], &r["status"], &r["mode"], &r["sizeMB"]][col],
        Page::Nodes => [
            &r["version"],
            &r["status"],
            &m["cpuPercent"],
            &m["memoryUsedBytes"],
        ][col],
    }
}

fn compare(page: Page, a: &Value, b: &Value, col: usize, desc: bool) -> Ordering {
    let direction = |order: Ordering| if desc { order.reverse() } else { order };
    if col == 0 {
        return direction(
            name(page, a)
                .to_lowercase()
                .cmp(&name(page, b).to_lowercase()),
        );
    }
    let (left, right) = if col == 4 {
        (deadline(a).map(Value::from), deadline(b).map(Value::from))
    } else {
        (None, None)
    };
    let a = left.as_ref().unwrap_or_else(|| {
        if col == 4 {
            &Value::Null
        } else {
            field(page, a, col)
        }
    });
    let b = right.as_ref().unwrap_or_else(|| {
        if col == 4 {
            &Value::Null
        } else {
            field(page, b, col)
        }
    });
    if a.is_null() || b.is_null() {
        return a.is_null().cmp(&b.is_null());
    }
    direction(match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        _ => text(a).cmp(&text(b)),
    })
}

impl Inventory {
    pub fn rebuild(&mut self, page: Page, rows: &[Value], query: &str) {
        let needle = query.trim().to_lowercase();
        let filter = self.filter.to_lowercase();
        self.visible = (0..rows.len())
            .filter(|&i| {
                let r = &rows[i];
                (filter.is_empty() || r["state"] == filter)
                    && (needle.is_empty()
                        || [
                            id(page, r),
                            name(page, r).as_str(),
                            original_name(page, r).as_str(),
                            r["templateID"].as_str().unwrap_or_default(),
                            field(page, r, 1).as_str().unwrap_or_default(),
                        ]
                        .iter()
                        .any(|s| s.to_lowercase().contains(&needle)))
            })
            .collect();
        if let Some((col, desc)) = self.sort {
            self.visible
                .sort_by(|&a, &b| compare(page, &rows[a], &rows[b], col, desc));
        }
        let shown = self
            .visible
            .iter()
            .map(|&i| id(page, &rows[i]))
            .collect::<HashSet<_>>();
        self.checked.retain(|key| shown.contains(key.as_str()));
        self.cursor.take_if(|key| !shown.contains(key.as_str()));
        self.anchor.take_if(|key| !shown.contains(key.as_str()));
    }

    pub fn toggle(&mut self, key: &str, range: bool, rows: &[Value]) {
        let keys = |i: usize| id(Page::Sandboxes, &rows[i]);
        if range
            && let Some(start) = self
                .visible
                .iter()
                .position(|&i| Some(keys(i)) == self.anchor.as_deref())
            && let Some(end) = self.visible.iter().position(|&i| keys(i) == key)
        {
            self.checked.extend(
                self.visible[start.min(end)..=start.max(end)]
                    .iter()
                    .map(|&i| keys(i).to_owned()),
            );
        } else if !self.checked.remove(key) {
            self.checked.insert(key.into());
        }
        self.anchor = Some(key.into());
    }
}

#[cfg(test)]
mod tests {
    use super::{HashSet, Inventory, Page, deadline};
    use serde_json::json;
    #[test]
    fn resource_sort_preserves_unknown_and_zero() {
        let rows = [
            json!({"sandboxID":"unknown"}),
            json!({"sandboxID":"a","metrics":{"diskUsed":3,"reclaimableBytes":0}}),
            json!({"sandboxID":"b","metrics":{"diskUsed":1,"reclaimableBytes":2}}),
        ];
        let mut view = Inventory {
            sort: Some((6, true)),
            ..Default::default()
        };
        view.rebuild(Page::Sandboxes, &rows, "");
        assert_eq!(view.visible, [2, 1, 0]);
        view.sort = Some((5, true));
        view.rebuild(Page::Sandboxes, &rows, "");
        assert_eq!(view.visible, [1, 2, 0]);
    }
    #[test]
    fn range_follows_numeric_sort_and_filters_exclude_hidden_targets() {
        let mut rows = [("a", Some(3)), ("b", None), ("c", Some(12)), ("d", Some(4))].map(
            |(id, cpu)| json!({"sandboxID":id,"metrics":{"cpuUsedPct":cpu},"state":"running"}),
        );
        let mut view = Inventory {
            sort: Some((2, true)),
            ..Default::default()
        };
        view.rebuild(Page::Sandboxes, &rows, "");
        assert_eq!(view.visible, [2, 3, 0, 1]);
        view.toggle("c", false, &rows);
        view.toggle("a", true, &rows);
        assert_eq!(view.checked.len(), 3);
        rows.reverse();
        let paused = rows.iter_mut().find(|row| row["sandboxID"] == "d").unwrap();
        paused["state"] = json!("paused");
        view.filter = "Running";
        view.rebuild(Page::Sandboxes, &rows, "");
        assert_eq!(view.checked, HashSet::from(["c".into(), "a".into()]));
        view.rebuild(Page::Sandboxes, &rows, "C");
        assert_eq!(view.checked, HashSet::from(["c".into()]));
    }
    #[test]
    fn paused_deadline_uses_retention_not_running_timeout() {
        let mut row = json!({"state":"paused","endAt":"2026-01-01T12:00:00Z"});
        assert_eq!(deadline(&row), None);
        row["expiresAt"] = json!("1970-01-01T01:00:00+01:00");
        assert_eq!(deadline(&row), Some(0));
    }
}

#[cfg(test)]
mod template_names {
    use super::{Inventory, Page, name};

    #[test]
    fn template_search_and_title_use_server_names() {
        let row =
            serde_json::json!({"templateID":"tpl-a","names":["python"],"_displayName":"legacy"});
        assert_eq!(name(Page::Templates, &row), "python");
        let mut inventory = Inventory::default();
        inventory.rebuild(Page::Templates, std::slice::from_ref(&row), "legacy");
        assert!(inventory.visible.is_empty());
        inventory.rebuild(Page::Templates, &[row], "python");
        assert_eq!(inventory.visible, [0]);
    }
}
