// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=297dd16';
import { ownRows } from './own-rows.js?v=297dd16';
import { fuse } from './fuse.js?v=297dd16';
import { joins } from './joins.js?v=297dd16';
import { standard } from './standard.js?v=297dd16';
import { outer } from './outer.js?v=297dd16';
import { exact } from './exact.js?v=297dd16';
import { share } from './share.js?v=297dd16';
import { inline } from './inline.js?v=297dd16';
import { renames } from './renames.js?v=297dd16';
import { prune } from './prune.js?v=297dd16';
import { pipe } from '../check.js?v=297dd16';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
