//! The trees that a coded or Cloudcast transfer uses.

use crate::node::config::LosslessConfig;

const MAX_TREES: usize = u8::MAX as usize;

/// Resolve and validate the configured trees.
pub(super) fn derive_sender_tree_ids(config: &LosslessConfig) -> Result<Vec<u16>, String> {
    let tree_ids = config.fec_default_tree_ids.clone();
    let Some(&last) = tree_ids.last() else {
        return Err("fec_default_tree_ids must be non-empty for fec sender sessions".into());
    };
    if !tree_ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(format!(
            "fec tree_ids must be sorted ascending and unique (got {tree_ids:?})"
        ));
    }
    if last > 255 {
        return Err(format!(
            "fec_default_tree_ids must be in 0..=255 (got {last})"
        ));
    }
    if tree_ids.len() > MAX_TREES {
        return Err(format!(
            "configured fec tree_ids length {} exceeds the limit of {MAX_TREES}",
            tree_ids.len()
        ));
    }
    Ok(tree_ids)
}

fn normalize_cloudcast_tree_weights(tree_count: usize, configured: &[f64]) -> Vec<f64> {
    if tree_count == 0 {
        return Vec::new();
    }
    if configured.len() != tree_count {
        return vec![1.0; tree_count];
    }
    configured
        .iter()
        .map(|weight| {
            if weight.is_finite() && *weight > 0.0 {
                *weight
            } else {
                1.0
            }
        })
        .collect()
}

pub(super) fn derive_cloudcast_stripe_tree_ids(
    config: &LosslessConfig,
    tree_ids: &[u16],
) -> Vec<u16> {
    let explicit = config
        .cloudcast_stripe_tree_ids
        .iter()
        .copied()
        .filter(|tree_id| tree_ids.contains(tree_id))
        .collect::<Vec<_>>();
    if !explicit.is_empty() {
        return explicit;
    }

    let stripe_count = if config.cloudcast_stripes > 0 {
        config.cloudcast_stripes
    } else {
        tree_ids.len()
    };
    quantize_cloudcast_tree_weights(
        tree_ids,
        &normalize_cloudcast_tree_weights(tree_ids.len(), &config.fec_default_tree_weights),
        stripe_count,
    )
}

fn quantize_cloudcast_tree_weights(
    tree_ids: &[u16],
    weights: &[f64],
    stripe_count: usize,
) -> Vec<u16> {
    if tree_ids.is_empty() || stripe_count == 0 {
        return Vec::new();
    }
    let normalized_weights = if weights.len() == tree_ids.len() {
        weights.to_vec()
    } else {
        vec![1.0; tree_ids.len()]
    };
    let total_weight = normalized_weights
        .iter()
        .copied()
        .filter(|weight| weight.is_finite() && *weight > 0.0)
        .sum::<f64>();
    if total_weight <= 0.0 {
        return (0..stripe_count)
            .map(|idx| tree_ids[idx % tree_ids.len()])
            .collect();
    }

    let mut allocations = normalized_weights
        .iter()
        .enumerate()
        .map(|(idx, weight)| {
            let safe_weight = if weight.is_finite() && *weight > 0.0 {
                *weight
            } else {
                0.0
            };
            let exact = safe_weight / total_weight * stripe_count as f64;
            let floor = exact.floor() as usize;
            (idx, floor, exact - floor as f64)
        })
        .collect::<Vec<_>>();
    let assigned = allocations
        .iter()
        .map(|(_, floor, _)| *floor)
        .sum::<usize>();
    let remaining = stripe_count.saturating_sub(assigned);
    allocations.sort_by(|left, right| {
        right
            .2
            .partial_cmp(&left.2)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| tree_ids[left.0].cmp(&tree_ids[right.0]))
    });
    let allocation_count = allocations.len();
    for idx in 0..remaining {
        allocations[idx % allocation_count].1 += 1;
    }
    allocations.sort_by_key(|(idx, _, _)| *idx);

    let mut stripes = Vec::with_capacity(stripe_count);
    for (idx, count, _) in allocations {
        stripes.extend(std::iter::repeat_n(tree_ids[idx], count));
    }
    stripes
}

pub(super) fn cloudcast_used_tree_ids(stripe_tree_ids: &[u16]) -> Vec<u16> {
    let mut tree_ids = stripe_tree_ids.to_vec();
    tree_ids.sort_unstable();
    tree_ids.dedup();
    tree_ids
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trees(ids: impl IntoIterator<Item = u16>) -> Result<Vec<u16>, String> {
        derive_sender_tree_ids(&LosslessConfig {
            fec_default_tree_ids: ids.into_iter().collect(),
            ..Default::default()
        })
    }

    #[test]
    fn sender_rejects_tree_numbers_above_255() {
        assert_eq!(trees([0, 255]).unwrap(), [0, 255]);
        let error = trees([0, 255, 256]).unwrap_err();
        assert!(error.contains("256") && error.contains("255"), "{error}");
    }

    #[test]
    fn sender_rejects_missing_unsorted_repeated_or_too_many_trees() {
        for (ids, reason) in [
            (vec![], "non-empty"),
            (vec![2, 1], "[2, 1]"),
            (vec![1, 1], "[1, 1]"),
            ((0..=255).collect(), "256"),
        ] {
            let error = trees(ids).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
    }
    #[test]
    fn cloudcast_stripes_follow_the_weights_unless_a_table_is_given() {
        let mut config = LosslessConfig {
            fec_default_tree_weights: vec![3.0, 1.0],
            ..Default::default()
        };
        // Zero means one stripe per tree. With two stripes the lighter tree gets none.
        for (stripes, expected) in [(0, vec![3, 3]), (4, vec![3, 3, 3, 7])] {
            config.cloudcast_stripes = stripes;
            assert_eq!(derive_cloudcast_stripe_tree_ids(&config, &[3, 7]), expected);
        }
        // One weight for two trees counts as equal weights.
        config.fec_default_tree_weights.pop();
        assert_eq!(
            derive_cloudcast_stripe_tree_ids(&config, &[3, 7]),
            [3, 3, 7, 7]
        );

        config.cloudcast_stripe_tree_ids = vec![7, 9, 3, 7];
        let table = derive_cloudcast_stripe_tree_ids(&config, &[3, 7]);
        assert_eq!(table, [7, 3, 7]);
        assert_eq!(cloudcast_used_tree_ids(&table), [3, 7]);
    }
}
