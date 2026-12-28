// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=551d226';
import { ownRows } from './own-rows.js?v=551d226';
import { fuse } from './fuse.js?v=551d226';
import { joins } from './joins.js?v=551d226';
import { standard } from './standard.js?v=551d226';
import { outer } from './outer.js?v=551d226';
import { exact } from './exact.js?v=551d226';
import { share } from './share.js?v=551d226';
import { inline } from './inline.js?v=551d226';
import { renames } from './renames.js?v=551d226';
import { prune } from './prune.js?v=551d226';
import { pipe } from '../check.js?v=551d226';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
