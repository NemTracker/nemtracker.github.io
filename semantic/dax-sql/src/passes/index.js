// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=b40de1d';
import { ownRows } from './own-rows.js?v=b40de1d';
import { fuse } from './fuse.js?v=b40de1d';
import { joins } from './joins.js?v=b40de1d';
import { standard } from './standard.js?v=b40de1d';
import { outer } from './outer.js?v=b40de1d';
import { exact } from './exact.js?v=b40de1d';
import { share } from './share.js?v=b40de1d';
import { inline } from './inline.js?v=b40de1d';
import { renames } from './renames.js?v=b40de1d';
import { prune } from './prune.js?v=b40de1d';
import { pipe } from '../check.js?v=b40de1d';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
