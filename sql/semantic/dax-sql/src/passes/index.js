// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=9c51be1';
import { ownRows } from './own-rows.js?v=9c51be1';
import { fuse } from './fuse.js?v=9c51be1';
import { joins } from './joins.js?v=9c51be1';
import { standard } from './standard.js?v=9c51be1';
import { outer } from './outer.js?v=9c51be1';
import { exact } from './exact.js?v=9c51be1';
import { share } from './share.js?v=9c51be1';
import { inline } from './inline.js?v=9c51be1';
import { renames } from './renames.js?v=9c51be1';
import { prune } from './prune.js?v=9c51be1';
import { pipe } from '../check.js?v=9c51be1';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
