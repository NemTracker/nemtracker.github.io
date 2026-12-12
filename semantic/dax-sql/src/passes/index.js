// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=c409c0e';
import { ownRows } from './own-rows.js?v=c409c0e';
import { fuse } from './fuse.js?v=c409c0e';
import { joins } from './joins.js?v=c409c0e';
import { standard } from './standard.js?v=c409c0e';
import { outer } from './outer.js?v=c409c0e';
import { exact } from './exact.js?v=c409c0e';
import { share } from './share.js?v=c409c0e';
import { inline } from './inline.js?v=c409c0e';
import { renames } from './renames.js?v=c409c0e';
import { prune } from './prune.js?v=c409c0e';
import { pipe } from '../check.js?v=c409c0e';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
