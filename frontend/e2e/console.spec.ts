import {test,expect,type Page} from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';
import {mkdirSync} from 'node:fs';
import {randomUUID} from 'node:crypto';

const key=process.env.TASKFORGE_API_KEY;
if(!key) throw new Error('TASKFORGE_API_KEY required');
const api='http://127.0.0.1:8080';
const headers={Authorization:'Bearer '+key,'Content-Type':'application/json'};
let detailId:string;
test.beforeAll(async ({request})=>{
  mkdirSync('visual-review',{recursive:true});
  for(const [kind,payload,attempts] of [
    ['generate_report',{report_name:'quarterly-summary'},3],
    ['flaky_task',{failures_before_success:1},3],
    ['flaky_task',{failures_before_success:3},1],
    ['generate_report',{report_name:'inventory-report'},3],
  ] as const){
    const res=await request.post(api+'/jobs',{headers:{...headers,'Idempotency-Key':randomUUID()},data:{type:kind,payload,max_attempts:attempts,timeout_seconds:30}});
    expect(res.status()).toBe(202);
    const j=await res.json();
    if(kind==='flaky_task'&&attempts===3) detailId=j.id;
    await expect.poll(async()=>{const r=await request.get(api+'/jobs/'+j.id,{headers});return (await r.json()).status;},{timeout:30000}).toBe(attempts===1?'failed':'completed');
  }
});
async function inspect(page:Page,name:string){
  await page.evaluate(()=>document.fonts.ready);
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
  await page.screenshot({path:'visual-review/'+name+'.png',fullPage:true,animations:'disabled'});
  const results=await new AxeBuilder({page}).withTags(['wcag2a','wcag2aa','wcag21aa']).analyze();
  expect(results.violations.map(v=>({id:v.id,impact:v.impact,nodes:v.nodes.map(n=>n.target)}))).toEqual([]);
}

for(const [device,width,height] of [['desktop',1440,1000],['tablet',834,1112],['mobile',390,844]] as const){
  test('visual review '+device,async({page})=>{
    await page.setViewportSize({width,height});
    const errors:string[]=[];
    page.on('pageerror',e=>errors.push(e.message));
    for(const [path,title,ready,name] of [
      ['/','Overview','Recent jobs','overview'],
      ['/jobs','Jobs','generate_report','jobs'],
      ['/jobs/'+detailId,'flaky_task','Execution history','detail'],
      ['/playground','Playground','Request body','playground'],
      ['/health','System health','PostgreSQL','health'],
      ['/workers','Workers','Worker processes','workers'],
      ['/dead-letter','Dead letters','Failed jobs','dead-letter'],
    ] as const){
      await page.goto(path);
      await expect(page.getByRole('heading',{name:title,exact:true})).toBeVisible();
      await expect(page.getByText(ready,{exact:true}).filter({visible:true}).first()).toBeVisible();
      if(name==='overview'||name==='jobs'){
        const compact=width<=900;
        await expect(page.locator(compact?'.mobile-jobs li':'tbody tr').first()).toBeVisible();
        if(compact){
          await expect(page.locator('.desktop-jobs')).toBeHidden();
          await expect(page.locator('.mobile-jobs .status').first()).toBeVisible();
          await expect(page.locator('.mobile-jobs .job-card-meta').first()).toContainText('Attempts');
          expect(await page.locator('.mobile-jobs').evaluate(el=>el.scrollWidth<=el.clientWidth+1)).toBeTruthy();
        }
      }
      if(name==='playground') await expect(page.getByRole('heading',{name:'Expected behavior'})).toBeVisible();
      if(name==='health') await expect(page.getByRole('heading',{name:'Delivery backlog'})).toBeVisible();
      if(name==='detail') await expect(page.locator('.timeline li').first()).toBeVisible();
      if(name==='health') await expect(page.locator('main .status').first()).toHaveText('healthy');
      if(name==='workers') await expect(page.locator('.worker-list li').first()).toBeVisible();
      if(name==='dead-letter') await expect(page.locator('.dead-list li').first()).toBeVisible();
      await inspect(page,device+'-'+name);
    }
    expect(errors).toEqual([]);
  });
}

test('submit a job and inspect actual retry history',async({page})=>{
  await page.goto('/playground');
  await page.getByLabel('Job type').selectOption('flaky_task');
  await page.getByLabel('Failures before success').fill('1');
  await page.getByRole('button',{name:'Submit job'}).click();
  await expect(page).toHaveURL(/\/jobs\/[a-f0-9-]+$/);
  await expect(page.locator('.timeline .status').filter({hasText:'completed'})).toBeVisible({timeout:30000});
  await expect(page.locator('.timeline .status').filter({hasText:'retrying'})).toBeVisible();
  await page.getByRole('navigation').getByRole('link',{name:'Jobs',exact:true}).click();
  await page.getByLabel('Filter status').selectOption('failed');
  await expect(page.locator('tbody tr').first()).toBeVisible();
  await expect(page.locator('tbody .status').first()).toHaveText('failed');
  await page.getByLabel('Search jobs').fill('no-such-job-'+randomUUID());
  await page.getByRole('button',{name:'Search',exact:true}).click();
  await expect(page.getByText('No jobs match this view.')).toBeVisible();
});

test('mobile job navigation and playground prediction',async({page})=>{
  await page.setViewportSize({width:390,height:844});
  await page.goto('/jobs');
  await expect(page.locator('.mobile-jobs li').first()).toBeVisible();
  await page.locator('.mobile-jobs li a').first().click();
  await expect(page).toHaveURL(/\/jobs\/[a-f0-9-]+$/);
  await expect(page.getByRole('heading',{name:'Execution history'})).toBeVisible();
  await page.getByRole('navigation').getByRole('link',{name:'Playground'}).click();
  await page.getByLabel('Job type').selectOption('flaky_task');
  await page.getByLabel('Failures before success').fill('3');
  await page.getByLabel('Maximum attempts').fill('1');
  await expect(page.getByText('The job exhausts its attempt budget and is marked failed.')).toBeVisible();
});

test('redrive preserves original and deduplicates repeated requests',async({page,request})=>{
  await page.goto('/dead-letter');
  const first=page.locator('.dead-list li').first();
  await expect(first).toBeVisible();
  const href=await first.getByRole('link').first().getAttribute('href');
  const original=href!.split('/').pop()!;
  await first.getByRole('button',{name:'Redrive job'}).click();
  await first.getByRole('button',{name:'Confirm redrive'}).click();
  await expect(page).toHaveURL(/\/jobs\/[a-f0-9-]+$/);
  const child=page.url().split('/').pop()!;
  expect(child).not.toBe(original);
  const replay=await request.post(api+'/jobs/'+original+'/redrive',{headers});
  expect(replay.status()).toBe(200);
  expect((await replay.json()).id).toBe(child);
  const source=await request.get(api+'/jobs/'+original,{headers});
  expect((await source.json()).status).toBe('failed');
  const denied=await request.post(api+'/jobs/'+detailId+'/redrive',{headers});
  expect(denied.status()).toBe(409);
});
