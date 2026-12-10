//! Vector math, rank fusion, grouping and a line diff.

use similar::{ChangeTag, TextDiff};
use std::collections::BTreeMap;

/// Cosine similarity. 0 for empty or zero vectors.
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let (mut dot, mut na, mut nb) = (0f32, 0f32, 0f32);
    for (x, y) in a.iter().zip(b) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na.sqrt() * nb.sqrt())
    }
}

/// Scale a vector to length 1 in place.
pub fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter_mut().for_each(|x| *x /= norm);
    }
}

/// Reciprocal rank fusion of several ranked lists. Items found by more lists,
/// and nearer the top, get a higher score. Returns items by score, best first.
pub fn rrf<T: Ord + Clone>(lists: &[Vec<T>]) -> Vec<(T, f32)> {
    const K: f32 = 60.0;
    let mut scores: BTreeMap<T, f32> = BTreeMap::new();
    for list in lists {
        for (rank, item) in list.iter().enumerate() {
            *scores.entry(item.clone()).or_default() += 1.0 / (K + rank as f32 + 1.0);
        }
    }
    let mut out: Vec<(T, f32)> = scores.into_iter().collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out
}

/// Split items into `groups` groups of similar vectors, each with at least
/// `min_size` items when that is possible. Returns the item indexes of each
/// group. The result depends only on the input (no randomness).
pub fn split_groups(vectors: &[Vec<f32>], groups: usize, min_size: usize) -> Vec<Vec<usize>> {
    let n = vectors.len();
    let k = groups.clamp(1, n.max(1));
    if n == 0 {
        return vec![];
    }
    let dim = vectors[0].len();
    let mean = |idx: &[usize]| {
        let mut m = vec![0f32; dim];
        for &i in idx {
            for (a, b) in m.iter_mut().zip(&vectors[i]) {
                *a += b;
            }
        }
        normalize(&mut m);
        m
    };
    // Farthest-point start: first the item least like the mean, then each time
    // the item least like the centers so far.
    let all: Vec<usize> = (0..n).collect();
    let center = mean(&all);
    let first = (0..n)
        .min_by(|&a, &b| cosine(&vectors[a], &center).total_cmp(&cosine(&vectors[b], &center)))
        .expect("n > 0");
    let mut centers = vec![vectors[first].clone()];
    while centers.len() < k {
        let next = (0..n)
            .min_by(|&a, &b| {
                let near = |i: usize| {
                    centers
                        .iter()
                        .map(|c| cosine(&vectors[i], c))
                        .fold(f32::MIN, f32::max)
                };
                near(a).total_cmp(&near(b))
            })
            .expect("n > 0");
        centers.push(vectors[next].clone());
    }
    let mut assign = vec![0usize; n];
    for _ in 0..8 {
        for i in 0..n {
            assign[i] = (0..k)
                .max_by(|&a, &b| {
                    cosine(&vectors[i], &centers[a])
                        .total_cmp(&cosine(&vectors[i], &centers[b]))
                        .then(b.cmp(&a))
                })
                .expect("k > 0");
        }
        for (g, c) in centers.iter_mut().enumerate() {
            let members: Vec<usize> = (0..n).filter(|&i| assign[i] == g).collect();
            if !members.is_empty() {
                *c = mean(&members);
            }
        }
    }
    // Balance: fill small groups from the largest group with its best-fitting item.
    let want = min_size.min(n / k);
    loop {
        let size = |g: usize| assign.iter().filter(|&&a| a == g).count();
        let Some(small) = (0..k).find(|&g| size(g) < want) else {
            break;
        };
        let big = (0..k).max_by_key(|&g| size(g)).expect("k > 0");
        let Some(mover) = (0..n).filter(|&i| assign[i] == big).max_by(|&a, &b| {
            cosine(&vectors[a], &centers[small]).total_cmp(&cosine(&vectors[b], &centers[small]))
        }) else {
            break;
        };
        assign[mover] = small;
    }
    let mut out: Vec<Vec<usize>> = (0..k)
        .map(|g| (0..n).filter(|&i| assign[i] == g).collect())
        .collect();
    out.retain(|g| !g.is_empty());
    out
}

/// A line diff of two texts: `-` old lines, `+` new lines, two spaces for
/// lines that did not change. Used in pull request descriptions.
pub fn line_diff(old: &str, new: &str) -> String {
    let diff = TextDiff::from_lines(old, new);
    let mut out = String::new();
    for change in diff.iter_all_changes() {
        let sign = match change.tag() {
            ChangeTag::Delete => "- ",
            ChangeTag::Insert => "+ ",
            ChangeTag::Equal => "  ",
        };
        out.push_str(sign);
        out.push_str(change.value().trim_end_matches('\n'));
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_basics() {
        assert!((cosine(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-6);
        assert!(cosine(&[1.0, 0.0], &[0.0, 1.0]).abs() < 1e-6);
        assert_eq!(cosine(&[], &[]), 0.0);
        assert_eq!(cosine(&[0.0, 0.0], &[1.0, 0.0]), 0.0);
    }

    #[test]
    fn rrf_prefers_items_in_both_lists() {
        let fused = rrf(&[vec!["a", "b", "c"], vec!["c", "d"]]);
        assert_eq!(fused[0].0, "c");
        assert_eq!(fused.len(), 4);
    }

    #[test]
    fn split_makes_balanced_similar_groups() {
        // Two clear clusters of 9 and 8 items.
        let mut v = Vec::new();
        for i in 0..9 {
            v.push(vec![1.0, 0.01 * i as f32, 0.0]);
        }
        for i in 0..8 {
            v.push(vec![0.0, 0.01 * i as f32, 1.0]);
        }
        let g = split_groups(&v, 2, 4);
        assert_eq!(g.len(), 2);
        let mut sizes: Vec<usize> = g.iter().map(Vec::len).collect();
        sizes.sort();
        assert_eq!(sizes, [8, 9]);
        for group in &g {
            let first_cluster = group.iter().filter(|&&i| i < 9).count();
            assert!(first_cluster == 0 || first_cluster == group.len());
        }
        // The same input gives the same output.
        assert_eq!(g, split_groups(&v, 2, 4));
    }

    #[test]
    fn split_fills_small_groups() {
        // 16 near-equal items and one outlier: the outlier group is filled up to 4.
        let mut v: Vec<Vec<f32>> = (0..16).map(|i| vec![1.0, 0.001 * i as f32]).collect();
        v.push(vec![0.0, 1.0]);
        let g = split_groups(&v, 2, 4);
        assert!(g.iter().all(|x| x.len() >= 4), "{g:?}");
        assert_eq!(g.iter().map(Vec::len).sum::<usize>(), 17);
        assert!(split_groups(&[], 2, 4).is_empty());
        assert_eq!(split_groups(&[vec![1.0]], 3, 4), [[0]]);
    }

    #[test]
    fn diff_marks_lines() {
        let d = line_diff("timeout: 30s\nretries: 3\n", "timeout: 10s\nretries: 3\n");
        assert_eq!(d, "- timeout: 30s\n+ timeout: 10s\n  retries: 3\n");
    }
}
