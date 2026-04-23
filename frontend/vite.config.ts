import{defineConfig}from'vite';import react from'@vitejs/plugin-react';
export default defineConfig({plugins:[react()],server:{port:3001,proxy:{'/events':{target:'http://localhost:4001',changeOrigin:true},'/analytics':{target:'http://localhost:4001',changeOrigin:true},'/stream':{target:'http://localhost:4001',changeOrigin:true}}}});
