// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=89469b6';
import { ownRows } from './own-rows.js?v=89469b6';
import { fuse } from './fuse.js?v=89469b6';
import { joins } from './joins.js?v=89469b6';
import { standard } from './standard.js?v=89469b6';
import { outer } from './outer.js?v=89469b6';
import { exact } from './exact.js?v=89469b6';
import { share } from './share.js?v=89469b6';
import { inline } from './inline.js?v=89469b6';
import { renames } from './renames.js?v=89469b6';
import { prune } from './prune.js?v=89469b6';
import { pipe } from '../check.js?v=89469b6';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
