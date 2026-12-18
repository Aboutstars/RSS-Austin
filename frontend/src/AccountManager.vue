<script setup lang="ts">
import {computed,onMounted,ref} from 'vue'
import Field from './Field.vue'
import Icon from './Icon.vue'
import {asList,channelLabel,itemId,manage,messageOf,qstr,ManagementError} from './manage'
import type {Account} from './manage'
const rows=ref<Account[]>([]),q=ref(''),filter=ref(''),loading=ref(false),busy=ref(false),error=ref(''),notice=ref(''),good=ref(false)
let ticket=0
const details=ref<Account|null>(null),editor=ref<Account|null>(null),field=ref('')
const shown=computed(()=>rows.value.filter(x=>!filter.value||x.channel===filter.value))
async function load(){const n=++ticket;loading.value=true;error.value='';try{const out=asList<Account>(await manage('/accounts'+qstr({q:q.value.trim()})));if(n===ticket){rows.value=out;good.value=true}}catch(e){if(n===ticket){error.value=messageOf(e);good.value=false;rows.value=[]}}finally{if(n===ticket)loading.value=false}}
function add(){editor.value={id:'',name:'',channel:'EMAIL',configRef:'qq-smtp'};details.value=null;error.value='';notice.value='';field.value=''}
async function view(row:Account,edit=false){if(busy.value)return;busy.value=true;notice.value='';error.value='';try{const out=await manage<Account>('/accounts/'+itemId(row.id));if(edit){editor.value={...out};details.value=null;field.value=''}else details.value=out}catch(e){error.value=messageOf(e)}finally{busy.value=false}}
async function save(){const a=editor.value;if(!a||busy.value)return;field.value='';error.value='';notice.value='';busy.value=true
 try{await manage('/accounts'+(a.id?'/'+itemId(a.id):''),a.id?'PUT':'POST',{name:a.name.trim(),channel:a.channel,configRef:a.configRef.trim()});editor.value=null;notice.value='账号已保存。';await load()}
 catch(e){error.value=messageOf(e);field.value=e instanceof ManagementError?e.field||'':''}finally{busy.value=false}}
async function remove(a:Account){if(busy.value||!window.confirm('删除该账号记录？不会删除部署配置或凭据。'))return;busy.value=true;error.value='';notice.value='';try{await manage('/accounts/'+itemId(a.id),'DELETE');details.value=null;notice.value='账号记录已删除。';await load()}catch(e){error.value=messageOf(e)}finally{busy.value=false}}
onMounted(()=>void load())
</script>
<template>
<section v-if="editor" class="card management-page">
 <div class="card-head"><div><div class="eyebrow">ACCOUNT / CONFIGURATION</div><h2>{{editor.id?'编辑账号':'新建账号'}}</h2></div><button class="outline" :disabled="busy" @click="editor=null;error=''">返回列表</button></div>
 <p class="manage-sub">管理台仅记录对服务端配置的非秘密引用。Webhook、签名和 SMTP 授权码只由服务端运行者设置。</p>
 <form class="admin-form" @submit.prevent="save">
  <Field label="账号名称" for-id="account-name" :error="field==='name'?error:undefined"><input id="account-name" v-model="editor.name" maxlength="96" required></Field>
  <Field label="消息渠道" for-id="account-channel" :error="field==='channel'?error:undefined"><select id="account-channel" v-model="editor.channel" @change="editor.configRef=editor.channel==='EMAIL'?'qq-smtp':'feishu-webhook'"><option value="EMAIL">QQ 邮箱</option><option value="FEISHU">飞书机器人</option></select></Field>
  <Field label="部署配置引用（非秘密）" for-id="account-ref" :error="field==='configRef'?error:undefined"><input id="account-ref" v-model="editor.configRef" readonly autocomplete="off"></Field>
  <p class="micro">{{editor.channel==='EMAIL'?'示例仅为服务端预先创建的部署标识；不要填写邮箱地址或 SMTP 授权码。':'示例仅为服务端预先创建的部署标识；群别名在部署中配置，不在此处粘贴 Webhook。'}}</p>
  <p v-if="error" class="alert warn" role="alert">{{error}}</p>
  <div class="table-actions"><button class="primary" type="submit" :disabled="busy">{{busy?'保存中…':'保存账号'}}</button><button type="button" class="outline" :disabled="busy" @click="editor=null;error=''">取消</button></div>
 </form>
</section>
<section v-else-if="details" class="card management-page">
 <div class="card-head"><div><div class="eyebrow">ACCOUNT / DETAIL</div><h2>{{details.name}}</h2></div><button class="outline" @click="details=null;error=''">返回列表</button></div>
 <dl class="detail-grid"><div><dt>账号 ID</dt><dd><code>{{details.id}}</code></dd></div><div><dt>消息渠道</dt><dd>{{channelLabel(details.channel)}}</dd></div><div><dt>部署配置引用</dt><dd><code>{{details.configRef||'未提供'}}</code></dd></div></dl>
 <p v-if="error" class="alert warn" role="alert">{{error}}</p><div class="table-actions"><button class="outline" :disabled="busy" @click="view(details,true)">编辑账号</button><button class="text-btn danger" :disabled="busy" @click="remove(details)">删除账号</button></div>
</section>
<section v-else class="card management-page">
 <div class="card-head"><div><div class="eyebrow">CHANNEL / ACCOUNTS</div><h2>账号列表</h2></div><button class="primary" :disabled="!good||busy" @click="add"><span aria-hidden="true">＋</span> 新建账号</button></div>
 <form class="admin-filter" @submit.prevent="load"><Field label="关键字" for-id="account-search"><input id="account-search" v-model="q" placeholder="账号名称或 ID"></Field>
 <Field label="消息渠道" for-id="account-filter"><select id="account-filter" v-model="filter"><option value="">全部渠道</option><option value="EMAIL">QQ 邮箱</option><option value="FEISHU">飞书机器人</option></select></Field>
 <button class="outline" :disabled="loading">搜索</button></form>
 <p v-if="notice" class="ok-note" role="status">{{notice}}</p><p v-if="error" class="alert warn" role="alert">{{error}}</p>
 <div v-if="shown.length" class="scroll-table"><table><thead><tr><th>账号名称</th><th>账号 ID</th><th>消息渠道</th><th>配置引用</th><th>操作</th></tr></thead><tbody><tr v-for="a in shown" :key="a.id"><td><strong>{{a.name}}</strong></td><td><code>{{a.id}}</code></td><td>{{channelLabel(a.channel)}}</td><td><code>{{a.configRef||'—'}}</code></td>
 <td><div class="table-actions"><button class="text-btn" :disabled="busy" @click="view(a)">详情</button><button class="text-btn" :disabled="busy" @click="view(a,true)">编辑</button><button class="text-btn danger" :disabled="busy" @click="remove(a)">删除</button></div></td></tr></tbody></table></div>
 <div v-else class="empty"><Icon name="channels" :size="28"/><strong>{{loading?'读取中…':good?'没有匹配的账号':'账号服务暂不可用'}}</strong><p>已支持 QQ 邮箱和飞书；钉钉、企业微信、短信未接入。</p></div>
</section>
</template>
