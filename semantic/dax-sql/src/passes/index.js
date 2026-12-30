// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=fabef72';
import { ownRows } from './own-rows.js?v=fabef72';
import { fuse } from './fuse.js?v=fabef72';
import { joins } from './joins.js?v=fabef72';
import { standard } from './standard.js?v=fabef72';
import { outer } from './outer.js?v=fabef72';
import { exact } from './exact.js?v=fabef72';
import { share } from './share.js?v=fabef72';
import { inline } from './inline.js?v=fabef72';
import { renames } from './renames.js?v=fabef72';
import { prune } from './prune.js?v=fabef72';
import { pipe } from '../check.js?v=fabef72';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
