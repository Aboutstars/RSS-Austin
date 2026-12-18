<script setup lang="ts">
import { computed, ref } from 'vue'
import Field from './Field.vue'
import Icon from './Icon.vue'
import { channels, nameOf } from './model'
import type { Channel } from './model'
import { loadTemplates, templateKey } from './templates'
import type { Template } from './templates'

const emit = defineEmits<{compose:[template:Template]}>()
const list = ref<Template[]>([]), editing = ref<Template|null>(null)
const search = ref(''), channel = ref<Channel|''>(''), error = ref('')
const ready = ref(false)
try {
 list.value = loadTemplates(localStorage.getItem(templateKey))
 ready.value = true
} catch { error.value = '无法读取本机模板。请检查浏览器存储权限或数据。' }
const rows = computed(() => list.value.filter(t =>
 (!channel.value || t.channel === channel.value) &&
 (t.name.toLowerCase().includes(search.value.trim().toLowerCase()) || t.templateId.includes(search.value.trim()))))
function start(item?: Template) {
 error.value = ''
 editing.value = item ? {...item} : {
  id:crypto.randomUUID(), name:'', channel:channel.value || 'EMAIL', templateId:'1',
  messageType:'REALTIME', subject:'', content:''
 }
}
function persist(next:Template[]) {
 try {
  localStorage.setItem(templateKey, JSON.stringify(next))
  list.value = next
  error.value = ''
  return true
 } catch { error.value = '保存失败：浏览器无法写入本机存储。'; return false }
}
function save() {
 const item = editing.value
 if(!item)return
 const name = item.name.trim(), templateId = item.templateId.trim()
 if(!name || !/^\d+$/.test(templateId) || !Number.isSafeInteger(Number(templateId)) ||
    Number(templateId)<1 || !item.content.trim() || (item.channel==='EMAIL'&&!item.subject.trim())) {
  error.value = '请填写名称、正整数模板 ID 和正文；邮件还须填写主题。'
  return
 }
 const saved = {...item,name,templateId,subject:item.channel==='EMAIL'?item.subject:''}
 const next = list.value.some(t=>t.id===item.id) ? list.value.map(t=>t.id===item.id?saved:t) : [saved,...list.value]
 if(persist(next)) { editing.value=null; search.value=''; channel.value='' }
}
function remove(item:Template) {
 if(window.confirm('删除这条本机模板？已提交的消息不会受影响。'))persist(list.value.filter(t=>t.id!==item.id))
}
</script>

<template>
 <section v-if="editing" class="card template-editor" aria-label="模板编辑">
  <div class="card-head"><h2>{{list.some(t=>t.id===editing?.id)?'编辑模板':'新建模板'}}</h2>
   <button class="outline" @click="editing=null;error=''">返回列表</button></div>
  <form novalidate @submit.prevent="save">
   <div class="row"><Field label="模板名称" for-id="template-name"><input id="template-name" v-model="editing.name" maxlength="80"></Field>
    <Field label="发送渠道" for-id="template-channel"><select id="template-channel" v-model="editing.channel"><option v-for="c in channels" :key="c" :value="c">{{nameOf(c)}}</option></select></Field></div>
   <div class="row"><Field label="模板 ID" for-id="template-code"><input id="template-code" v-model="editing.templateId" inputmode="numeric"></Field>
    <Field label="消息类型" for-id="template-type"><select id="template-type" v-model="editing.messageType"><option value="REALTIME">实时提醒</option><option value="SUMMARY">订阅摘要</option></select></Field></div>
   <Field v-if="editing.channel==='EMAIL'" label="邮件主题" for-id="template-subject"><input id="template-subject" v-model="editing.subject"></Field>
   <Field label="消息正文" for-id="template-content"><textarea id="template-content" v-model="editing.content" rows="5"></textarea></Field>
   <p v-if="error" class="alert warn" role="alert">{{error}}</p>
   <div class="table-actions"><button class="primary" type="submit">保存到本机</button><button class="outline" type="button" @click="editing=null;error=''">取消</button></div>
  </form>
 </section>
 <section v-else class="card management-table">
  <div class="card-head"><h2>模板列表 <span class="count">{{list.length}}</span></h2><button class="primary" :disabled="!ready" @click="start()">＋ 新建模板</button></div>
  <div class="filter-bar">
   <Field label="搜索模板" for-id="template-search"><input id="template-search" v-model="search" placeholder="按名称或模板 ID 搜索"></Field>
   <Field label="发送渠道" for-id="template-filter"><select id="template-filter" v-model="channel"><option value="">全部渠道</option><option v-for="c in channels" :key="c" :value="c">{{nameOf(c)}}</option></select></Field>
  </div>
  <p v-if="error" class="alert warn" role="alert">{{error}}</p>
  <div v-if="rows.length" class="scroll-table"><table><thead><tr><th>模板名称</th><th>模板 ID</th><th>渠道</th><th>消息类型</th><th>操作</th></tr></thead>
   <tbody><tr v-for="item in rows" :key="item.id">
    <td><strong>{{item.name}}</strong></td><td><code>{{item.templateId}}</code></td>
    <td><span class="channel-cell"><Icon :name="item.channel==='EMAIL'?'mail':'feishu'" :size="16"/>{{nameOf(item.channel)}}</span></td>
    <td>{{item.messageType==='REALTIME'?'实时提醒':'订阅摘要'}}</td>
    <td><div class="table-actions"><button class="text-btn" @click="emit('compose',item)">试发</button><button class="text-btn" @click="start(item)">编辑</button><button class="text-btn danger" @click="remove(item)">删除</button></div></td>
   </tr></tbody></table></div>
  <div v-else class="empty"><Icon name="list" :size="26"/><strong>{{list.length?'未找到匹配模板':'还没有本机模板'}}</strong></div>
  <p class="micro">模板只保存在当前浏览器；试发先打开草稿，由你选择目标并手动提交。</p>
 </section>
</template>
