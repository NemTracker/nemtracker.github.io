// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=55da0c7';
import { ownRows } from './own-rows.js?v=55da0c7';
import { fuse } from './fuse.js?v=55da0c7';
import { joins } from './joins.js?v=55da0c7';
import { standard } from './standard.js?v=55da0c7';
import { outer } from './outer.js?v=55da0c7';
import { exact } from './exact.js?v=55da0c7';
import { share } from './share.js?v=55da0c7';
import { inline } from './inline.js?v=55da0c7';
import { renames } from './renames.js?v=55da0c7';
import { prune } from './prune.js?v=55da0c7';
import { pipe } from '../check.js?v=55da0c7';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
