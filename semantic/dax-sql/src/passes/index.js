// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=d62e25c';
import { ownRows } from './own-rows.js?v=d62e25c';
import { fuse } from './fuse.js?v=d62e25c';
import { joins } from './joins.js?v=d62e25c';
import { standard } from './standard.js?v=d62e25c';
import { outer } from './outer.js?v=d62e25c';
import { exact } from './exact.js?v=d62e25c';
import { share } from './share.js?v=d62e25c';
import { inline } from './inline.js?v=d62e25c';
import { renames } from './renames.js?v=d62e25c';
import { prune } from './prune.js?v=d62e25c';
import { pipe } from '../check.js?v=d62e25c';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
