// Local runtime only. Not selected by the deployment configuration.
export {Sentinel5e} from './index.mjs';
import {makeHandler} from './http.mjs';
export default {fetch:makeHandler({local:true})};
