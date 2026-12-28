// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=e5c3d9b';
import { ownRows } from './own-rows.js?v=e5c3d9b';
import { fuse } from './fuse.js?v=e5c3d9b';
import { joins } from './joins.js?v=e5c3d9b';
import { standard } from './standard.js?v=e5c3d9b';
import { outer } from './outer.js?v=e5c3d9b';
import { exact } from './exact.js?v=e5c3d9b';
import { share } from './share.js?v=e5c3d9b';
import { inline } from './inline.js?v=e5c3d9b';
import { renames } from './renames.js?v=e5c3d9b';
import { prune } from './prune.js?v=e5c3d9b';
import { pipe } from '../check.js?v=e5c3d9b';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
