// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=1d76839';
import { ownRows } from './own-rows.js?v=1d76839';
import { fuse } from './fuse.js?v=1d76839';
import { joins } from './joins.js?v=1d76839';
import { standard } from './standard.js?v=1d76839';
import { outer } from './outer.js?v=1d76839';
import { exact } from './exact.js?v=1d76839';
import { share } from './share.js?v=1d76839';
import { inline } from './inline.js?v=1d76839';
import { renames } from './renames.js?v=1d76839';
import { prune } from './prune.js?v=1d76839';
import { pipe } from '../check.js?v=1d76839';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
