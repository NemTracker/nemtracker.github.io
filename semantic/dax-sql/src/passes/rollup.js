// The order of these relational rewrites is part of the pipeline.
import { simplifyNullGuards } from './rollup/simplify-null-guards.js?v=9c51be1';
import { deferFdJoins } from './rollup/defer-fd-joins.js?v=9c51be1';
import { pushDistinctFkBelowJoin } from './rollup/push-distinct-fk-below-join.js?v=9c51be1';
import { pushAdditiveAggBelowJoin } from './rollup/push-additive-agg-below-join.js?v=9c51be1';
import { optimizeFanoutDcount } from './rollup/optimize-fanout-dcount.js?v=9c51be1';
import { deferDimAttrsAndLift } from './rollup/defer-dim-attrs-and-lift.js?v=9c51be1';
import { stripIdentityDimJoin } from './rollup/strip-identity-dim-join.js?v=9c51be1';
import { mergeDistinctAndMinMax } from './rollup/merge-distinct-and-min-max.js?v=9c51be1';
import { coalesceFilteredDistincts } from './rollup/coalesce-filtered-distincts.js?v=9c51be1';
import { rollupFromFiner } from './rollup/rollup-from-finer.js?v=9c51be1';
import { rollupCoarserDistincts } from './rollup/rollup-coarser-distincts.js?v=9c51be1';
import { dedupUnderInequalityDcount } from './rollup/dedup-under-inequality-dcount.js?v=9c51be1';
import { splitInequalityDcount } from './rollup/split-inequality-dcount.js?v=9c51be1';
import { simplifyFunctionalRangeJoin } from './rollup/simplify-functional-range-join.js?v=9c51be1';
import { simplifyRelAlgebra } from './rollup/simplify-rel-algebra.js?v=9c51be1';
import { collapseSelfWindow } from './rollup/collapse-self-window.js?v=9c51be1';
import { collapseRollupUnion } from './rollup/collapse-rollup-union.js?v=9c51be1';
import { mergeFilteredCounts } from './rollup/merge-filtered-counts.js?v=9c51be1';
import { fuseSiblingJoins } from './rollup/fuse-sibling-joins.js?v=9c51be1';
import { collapseCumulativeWindow } from './rollup/collapse-cumulative-window.js?v=9c51be1';
import { canonicalizeLeftJoins } from './rollup/canonicalize-left-joins.js?v=9c51be1';

export function rollupSteps(model, tableRows = null) {
  const step = (rewrite, suffix = '') => [rewrite.name + suffix, root => rewrite(root, model)];
  return [
    step(simplifyNullGuards),
    step(deferFdJoins),
    step(dedupUnderInequalityDcount),
    step(stripIdentityDimJoin),
    step(mergeDistinctAndMinMax),
    step(coalesceFilteredDistincts),
    step(rollupFromFiner),
    ['pushAdditiveAggBelowJoin', r => pushAdditiveAggBelowJoin(r, model, tableRows)],
    step(pushDistinctFkBelowJoin),
    step(rollupCoarserDistincts),
    step(optimizeFanoutDcount),
    step(splitInequalityDcount),
    step(simplifyFunctionalRangeJoin),
    step(simplifyRelAlgebra),
    step(simplifyFunctionalRangeJoin, '2'),
    step(simplifyRelAlgebra, '2'),
    step(mergeFilteredCounts),
    step(deferDimAttrsAndLift),
    step(fuseSiblingJoins),
    step(canonicalizeLeftJoins),
    step(collapseCumulativeWindow),
    step(collapseSelfWindow),
    step(collapseRollupUnion),
  ];
}
