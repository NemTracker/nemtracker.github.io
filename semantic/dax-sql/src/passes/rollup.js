// The order of these relational rewrites is part of the pipeline.
import { simplifyNullGuards } from './rollup/simplify-null-guards.js?v=e44b254';
import { deferFdJoins } from './rollup/defer-fd-joins.js?v=e44b254';
import { pushDistinctFkBelowJoin } from './rollup/push-distinct-fk-below-join.js?v=e44b254';
import { pushAdditiveAggBelowJoin } from './rollup/push-additive-agg-below-join.js?v=e44b254';
import { optimizeFanoutDcount } from './rollup/optimize-fanout-dcount.js?v=e44b254';
import { deferDimAttrsAndLift } from './rollup/defer-dim-attrs-and-lift.js?v=e44b254';
import { stripIdentityDimJoin } from './rollup/strip-identity-dim-join.js?v=e44b254';
import { mergeDistinctAndMinMax } from './rollup/merge-distinct-and-min-max.js?v=e44b254';
import { coalesceFilteredDistincts } from './rollup/coalesce-filtered-distincts.js?v=e44b254';
import { rollupFromFiner } from './rollup/rollup-from-finer.js?v=e44b254';
import { rollupCoarserDistincts } from './rollup/rollup-coarser-distincts.js?v=e44b254';
import { dedupUnderInequalityDcount } from './rollup/dedup-under-inequality-dcount.js?v=e44b254';
import { splitInequalityDcount } from './rollup/split-inequality-dcount.js?v=e44b254';
import { simplifyFunctionalRangeJoin } from './rollup/simplify-functional-range-join.js?v=e44b254';
import { simplifyRelAlgebra } from './rollup/simplify-rel-algebra.js?v=e44b254';
import { collapseSelfWindow } from './rollup/collapse-self-window.js?v=e44b254';
import { collapseRollupUnion } from './rollup/collapse-rollup-union.js?v=e44b254';
import { mergeFilteredCounts } from './rollup/merge-filtered-counts.js?v=e44b254';
import { fuseSiblingJoins } from './rollup/fuse-sibling-joins.js?v=e44b254';
import { collapseCumulativeWindow } from './rollup/collapse-cumulative-window.js?v=e44b254';
import { canonicalizeLeftJoins } from './rollup/canonicalize-left-joins.js?v=e44b254';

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
