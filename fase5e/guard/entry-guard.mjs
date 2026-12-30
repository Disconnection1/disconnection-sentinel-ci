// Candidate fail-closed production entry guard.
// This release contains no production coordinator, trusted ticket signer,
// cgroup/descendant isolation, or supported real launch path.
// A pilot grant MUST NEVER be elevated into production authorization.
// Do not import this barrier in a running bot until performing migration.
export function requireProductionPermit(){
 throw Error('SENTINEL_PRODUCTION_LOCKED');
}
export const productionStartAuthorized=false;
