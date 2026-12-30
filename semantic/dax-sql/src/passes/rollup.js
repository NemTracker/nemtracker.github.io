// The order of these relational rewrites is part of the pipeline.
import { simplifyNullGuards } from './rollup/simplify-null-guards.js?v=d21eb6e';
import { deferFdJoins } from './rollup/defer-fd-joins.js?v=d21eb6e';
import { pushDistinctFkBelowJoin } from './rollup/push-distinct-fk-below-join.js?v=d21eb6e';
import { pushAdditiveAggBelowJoin } from './rollup/push-additive-agg-below-join.js?v=d21eb6e';
import { optimizeFanoutDcount } from './rollup/optimize-fanout-dcount.js?v=d21eb6e';
import { deferDimAttrsAndLift } from './rollup/defer-dim-attrs-and-lift.js?v=d21eb6e';
import { stripIdentityDimJoin } from './rollup/strip-identity-dim-join.js?v=d21eb6e';
import { mergeDistinctAndMinMax } from './rollup/merge-distinct-and-min-max.js?v=d21eb6e';
import { coalesceFilteredDistincts } from './rollup/coalesce-filtered-distincts.js?v=d21eb6e';
import { rollupFromFiner } from './rollup/rollup-from-finer.js?v=d21eb6e';
import { rollupCoarserDistincts } from './rollup/rollup-coarser-distincts.js?v=d21eb6e';
import { dedupUnderInequalityDcount } from './rollup/dedup-under-inequality-dcount.js?v=d21eb6e';
import { splitInequalityDcount } from './rollup/split-inequality-dcount.js?v=d21eb6e';
import { simplifyFunctionalRangeJoin } from './rollup/simplify-functional-range-join.js?v=d21eb6e';
import { simplifyRelAlgebra } from './rollup/simplify-rel-algebra.js?v=d21eb6e';
import { collapseSelfWindow } from './rollup/collapse-self-window.js?v=d21eb6e';
import { collapseRollupUnion } from './rollup/collapse-rollup-union.js?v=d21eb6e';
import { mergeFilteredCounts } from './rollup/merge-filtered-counts.js?v=d21eb6e';
import { fuseSiblingJoins } from './rollup/fuse-sibling-joins.js?v=d21eb6e';
import { collapseCumulativeWindow } from './rollup/collapse-cumulative-window.js?v=d21eb6e';
import { canonicalizeLeftJoins } from './rollup/canonicalize-left-joins.js?v=d21eb6e';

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
