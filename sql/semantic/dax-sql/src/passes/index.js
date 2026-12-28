// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=ef9d612';
import { ownRows } from './own-rows.js?v=ef9d612';
import { fuse } from './fuse.js?v=ef9d612';
import { joins } from './joins.js?v=ef9d612';
import { standard } from './standard.js?v=ef9d612';
import { outer } from './outer.js?v=ef9d612';
import { exact } from './exact.js?v=ef9d612';
import { share } from './share.js?v=ef9d612';
import { inline } from './inline.js?v=ef9d612';
import { renames } from './renames.js?v=ef9d612';
import { prune } from './prune.js?v=ef9d612';
import { pipe } from '../check.js?v=ef9d612';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
