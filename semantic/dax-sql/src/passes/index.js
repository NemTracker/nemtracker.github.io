// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=e44b254';
import { ownRows } from './own-rows.js?v=e44b254';
import { fuse } from './fuse.js?v=e44b254';
import { joins } from './joins.js?v=e44b254';
import { standard } from './standard.js?v=e44b254';
import { outer } from './outer.js?v=e44b254';
import { exact } from './exact.js?v=e44b254';
import { share } from './share.js?v=e44b254';
import { inline } from './inline.js?v=e44b254';
import { renames } from './renames.js?v=e44b254';
import { prune } from './prune.js?v=e44b254';
import { pipe } from '../check.js?v=e44b254';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
