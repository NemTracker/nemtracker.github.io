// The order of these relational rewrites is part of the pipeline.
import { simplifyNullGuards } from './rollup/simplify-null-guards.js?v=f110a2f';
import { deferFdJoins } from './rollup/defer-fd-joins.js?v=f110a2f';
import { pushDistinctFkBelowJoin } from './rollup/push-distinct-fk-below-join.js?v=f110a2f';
import { pushAdditiveAggBelowJoin } from './rollup/push-additive-agg-below-join.js?v=f110a2f';
import { optimizeFanoutDcount } from './rollup/optimize-fanout-dcount.js?v=f110a2f';
import { deferDimAttrsAndLift } from './rollup/defer-dim-attrs-and-lift.js?v=f110a2f';
import { stripIdentityDimJoin } from './rollup/strip-identity-dim-join.js?v=f110a2f';
import { mergeDistinctAndMinMax } from './rollup/merge-distinct-and-min-max.js?v=f110a2f';
import { coalesceFilteredDistincts } from './rollup/coalesce-filtered-distincts.js?v=f110a2f';
import { rollupFromFiner } from './rollup/rollup-from-finer.js?v=f110a2f';
import { rollupCoarserDistincts } from './rollup/rollup-coarser-distincts.js?v=f110a2f';
import { dedupUnderInequalityDcount } from './rollup/dedup-under-inequality-dcount.js?v=f110a2f';
import { splitInequalityDcount } from './rollup/split-inequality-dcount.js?v=f110a2f';
import { simplifyFunctionalRangeJoin } from './rollup/simplify-functional-range-join.js?v=f110a2f';
import { simplifyRelAlgebra } from './rollup/simplify-rel-algebra.js?v=f110a2f';
import { collapseSelfWindow } from './rollup/collapse-self-window.js?v=f110a2f';
import { collapseRollupUnion } from './rollup/collapse-rollup-union.js?v=f110a2f';
import { mergeFilteredCounts } from './rollup/merge-filtered-counts.js?v=f110a2f';
import { fuseSiblingJoins } from './rollup/fuse-sibling-joins.js?v=f110a2f';
import { collapseCumulativeWindow } from './rollup/collapse-cumulative-window.js?v=f110a2f';
import { canonicalizeLeftJoins } from './rollup/canonicalize-left-joins.js?v=f110a2f';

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
