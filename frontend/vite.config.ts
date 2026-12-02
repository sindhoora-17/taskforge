import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';
export default defineConfig(({mode}) => {
  const env = loadEnv(mode, process.cwd(), '');
  const key = process.env.TASKFORGE_API_KEY || env.TASKFORGE_API_KEY;
  return {plugins:[react()],server:{host:'127.0.0.1',proxy:{
    '/api':{target:'http://127.0.0.1:8080',changeOrigin:true,
      rewrite:path=>path.replace(/^\/api/,''),
      configure:proxy=>proxy.on('proxyReq',req=>{
        req.removeHeader('origin');
        req.removeHeader('authorization');
        if(key) req.setHeader('Authorization','Bearer '+key);
      })}
  }}};
});
