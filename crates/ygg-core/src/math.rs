//! Vector math, grouping and a line diff.

use similar::{ChangeTag, TextDiff};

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

/// Split items into `groups` groups of similar vectors, each with at least
/// `min_size` items when that is possible. Returns the item indexes of each
/// group. The result depends only on the input (no randomness).
///
/// A vector of zeros is like no other: a model did not read that text. Such
/// items go to the smallest groups of the others.
pub fn split_groups(vectors: &[Vec<f32>], groups: usize, min_size: usize) -> Vec<Vec<usize>> {
    let known = |i: &usize| vectors[*i].iter().any(|x| *x != 0.0);
    let (known, unknown): (Vec<_>, Vec<_>) = (0..vectors.len()).partition(known);
    if unknown.is_empty() || known.len() < groups * min_size {
        return groups_of(vectors, groups, min_size);
    }
    let vectors: Vec<Vec<f32>> = known.iter().map(|&i| vectors[i].clone()).collect();
    let mut out = groups_of(&vectors, groups, min_size);
    for i in out.iter_mut().flatten() {
        *i = known[*i];
    }
    for i in unknown {
        if let Some(group) = out.iter_mut().min_by_key(|g| g.len()) {
            group.push(i);
        }
    }
    out.iter_mut().for_each(|g| g.sort_unstable());
    out
}

fn groups_of(vectors: &[Vec<f32>], groups: usize, min_size: usize) -> Vec<Vec<usize>> {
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
    use std::collections::BTreeSet;

    #[test]
    fn cosine_basics() {
        assert!((cosine(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-6);
        assert!(cosine(&[1.0, 0.0], &[0.0, 1.0]).abs() < 1e-6);
        assert_eq!(cosine(&[], &[]), 0.0);
        assert_eq!(cosine(&[0.0, 0.0], &[1.0, 0.0]), 0.0);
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

    /// The model did not read some of the texts, so their vectors say nothing.
    #[test]
    fn vectors_of_zeros_do_not_change_the_groups() {
        // Real models find something in common in all texts.
        let one = |i: usize| vec![1.0, 0.01 * i as f32, 0.5];
        let other = |i: usize| vec![0.5, 0.01 * i as f32, 1.0];
        for zeros in 1..4 {
            let mut v: Vec<Vec<f32>> = (0..zeros).map(|_| vec![0.0; 3]).collect();
            v.extend((0..9).map(one).chain((0..8).map(other)));
            let groups = split_groups(&v, 2, 4);
            let mut all = groups.concat();
            all.sort();
            assert_eq!(all, (0..17 + zeros).collect::<Vec<_>>());
            for group in &groups {
                assert!(group.is_sorted());
                let known = group.iter().filter(|i| **i >= zeros);
                let kinds: BTreeSet<bool> = known.map(|i| *i < zeros + 9).collect();
                assert_eq!(kinds.len(), 1, "{groups:?}");
            }
            // They go where there is most room.
            let sizes = groups.iter().map(Vec::len);
            assert_eq!(
                sizes.clone().max().unwrap() - sizes.min().unwrap(),
                (zeros + 1) % 2
            );
        }
        // Too few texts with a meaning, or none. The node is still too large.
        for known in [0, 1, 5] {
            let mut v = vec![vec![0.0; 3]; 17 - known];
            v.extend((0..known).map(one));
            let groups = split_groups(&v, 2, 4);
            assert!(groups.len() == 2 && groups.iter().all(|g| g.len() >= 4));
            assert_eq!(groups.concat().len(), 17);
        }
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
