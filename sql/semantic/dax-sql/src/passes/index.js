// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=e15b628';
import { ownRows } from './own-rows.js?v=e15b628';
import { fuse } from './fuse.js?v=e15b628';
import { joins } from './joins.js?v=e15b628';
import { standard } from './standard.js?v=e15b628';
import { outer } from './outer.js?v=e15b628';
import { exact } from './exact.js?v=e15b628';
import { share } from './share.js?v=e15b628';
import { inline } from './inline.js?v=e15b628';
import { renames } from './renames.js?v=e15b628';
import { prune } from './prune.js?v=e15b628';
import { pipe } from '../check.js?v=e15b628';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
