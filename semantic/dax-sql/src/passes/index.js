// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=c27ce8f';
import { ownRows } from './own-rows.js?v=c27ce8f';
import { fuse } from './fuse.js?v=c27ce8f';
import { joins } from './joins.js?v=c27ce8f';
import { standard } from './standard.js?v=c27ce8f';
import { outer } from './outer.js?v=c27ce8f';
import { exact } from './exact.js?v=c27ce8f';
import { share } from './share.js?v=c27ce8f';
import { inline } from './inline.js?v=c27ce8f';
import { renames } from './renames.js?v=c27ce8f';
import { prune } from './prune.js?v=c27ce8f';
import { pipe } from '../check.js?v=c27ce8f';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
