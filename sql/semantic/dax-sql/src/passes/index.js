// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=a717e28';
import { ownRows } from './own-rows.js?v=a717e28';
import { fuse } from './fuse.js?v=a717e28';
import { joins } from './joins.js?v=a717e28';
import { standard } from './standard.js?v=a717e28';
import { outer } from './outer.js?v=a717e28';
import { exact } from './exact.js?v=a717e28';
import { share } from './share.js?v=a717e28';
import { inline } from './inline.js?v=a717e28';
import { renames } from './renames.js?v=a717e28';
import { prune } from './prune.js?v=a717e28';
import { pipe } from '../check.js?v=a717e28';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
