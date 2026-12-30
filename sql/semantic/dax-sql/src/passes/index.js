// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=f110a2f';
import { ownRows } from './own-rows.js?v=f110a2f';
import { fuse } from './fuse.js?v=f110a2f';
import { joins } from './joins.js?v=f110a2f';
import { standard } from './standard.js?v=f110a2f';
import { outer } from './outer.js?v=f110a2f';
import { exact } from './exact.js?v=f110a2f';
import { share } from './share.js?v=f110a2f';
import { inline } from './inline.js?v=f110a2f';
import { renames } from './renames.js?v=f110a2f';
import { prune } from './prune.js?v=f110a2f';
import { pipe } from '../check.js?v=f110a2f';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
