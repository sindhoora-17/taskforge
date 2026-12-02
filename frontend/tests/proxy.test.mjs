import {test} from 'node:test';
import assert from 'node:assert/strict';
import {allowed} from '../api/proxy.js';
test('proxy allowlist excludes operator actions and arbitrary URLs',()=>{
 assert.equal(allowed('GET','/jobs'),true);
 assert.equal(allowed('POST','/jobs'),true);
 assert.equal(allowed('GET','/jobs/00000000-0000-4000-8000-000000000000/events'),true);
 for(const path of ['/jobs/00000000-0000-4000-8000-000000000000/redrive','/health/ready','//evil.example','/../metrics','/metrics/internal'])assert.equal(allowed('POST',path),false);
 assert.equal(allowed('GET','/jobs/invalid'),false);
 assert.equal(allowed('DELETE','/jobs'),false);
});
