// The order of these relational rewrites is part of the pipeline.
import { simplifyNullGuards } from './rollup/simplify-null-guards.js?v=a8ee645';
import { deferFdJoins } from './rollup/defer-fd-joins.js?v=a8ee645';
import { pushDistinctFkBelowJoin } from './rollup/push-distinct-fk-below-join.js?v=a8ee645';
import { pushAdditiveAggBelowJoin } from './rollup/push-additive-agg-below-join.js?v=a8ee645';
import { optimizeFanoutDcount } from './rollup/optimize-fanout-dcount.js?v=a8ee645';
import { deferDimAttrsAndLift } from './rollup/defer-dim-attrs-and-lift.js?v=a8ee645';
import { stripIdentityDimJoin } from './rollup/strip-identity-dim-join.js?v=a8ee645';
import { mergeDistinctAndMinMax } from './rollup/merge-distinct-and-min-max.js?v=a8ee645';
import { coalesceFilteredDistincts } from './rollup/coalesce-filtered-distincts.js?v=a8ee645';
import { rollupFromFiner } from './rollup/rollup-from-finer.js?v=a8ee645';
import { rollupCoarserDistincts } from './rollup/rollup-coarser-distincts.js?v=a8ee645';
import { dedupUnderInequalityDcount } from './rollup/dedup-under-inequality-dcount.js?v=a8ee645';
import { splitInequalityDcount } from './rollup/split-inequality-dcount.js?v=a8ee645';
import { simplifyFunctionalRangeJoin } from './rollup/simplify-functional-range-join.js?v=a8ee645';
import { simplifyRelAlgebra } from './rollup/simplify-rel-algebra.js?v=a8ee645';
import { collapseSelfWindow } from './rollup/collapse-self-window.js?v=a8ee645';
import { collapseRollupUnion } from './rollup/collapse-rollup-union.js?v=a8ee645';
import { mergeFilteredCounts } from './rollup/merge-filtered-counts.js?v=a8ee645';
import { fuseSiblingJoins } from './rollup/fuse-sibling-joins.js?v=a8ee645';
import { collapseCumulativeWindow } from './rollup/collapse-cumulative-window.js?v=a8ee645';
import { canonicalizeLeftJoins } from './rollup/canonicalize-left-joins.js?v=a8ee645';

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
