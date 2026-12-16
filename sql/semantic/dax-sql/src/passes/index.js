// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=00a50b9';
import { ownRows } from './own-rows.js?v=00a50b9';
import { fuse } from './fuse.js?v=00a50b9';
import { joins } from './joins.js?v=00a50b9';
import { standard } from './standard.js?v=00a50b9';
import { outer } from './outer.js?v=00a50b9';
import { exact } from './exact.js?v=00a50b9';
import { share } from './share.js?v=00a50b9';
import { inline } from './inline.js?v=00a50b9';
import { renames } from './renames.js?v=00a50b9';
import { prune } from './prune.js?v=00a50b9';
import { pipe } from '../check.js?v=00a50b9';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
