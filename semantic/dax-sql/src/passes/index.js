// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=12905a0';
import { ownRows } from './own-rows.js?v=12905a0';
import { fuse } from './fuse.js?v=12905a0';
import { joins } from './joins.js?v=12905a0';
import { standard } from './standard.js?v=12905a0';
import { outer } from './outer.js?v=12905a0';
import { exact } from './exact.js?v=12905a0';
import { share } from './share.js?v=12905a0';
import { inline } from './inline.js?v=12905a0';
import { renames } from './renames.js?v=12905a0';
import { prune } from './prune.js?v=12905a0';
import { pipe } from '../check.js?v=12905a0';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
