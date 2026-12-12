// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=07d9d58';
import { ownRows } from './own-rows.js?v=07d9d58';
import { fuse } from './fuse.js?v=07d9d58';
import { joins } from './joins.js?v=07d9d58';
import { standard } from './standard.js?v=07d9d58';
import { outer } from './outer.js?v=07d9d58';
import { exact } from './exact.js?v=07d9d58';
import { share } from './share.js?v=07d9d58';
import { inline } from './inline.js?v=07d9d58';
import { renames } from './renames.js?v=07d9d58';
import { prune } from './prune.js?v=07d9d58';
import { pipe } from '../check.js?v=07d9d58';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
