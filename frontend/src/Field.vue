<script setup lang="ts">defineProps<{label:string,forId:string,error?:string}>()</script>
<template><div class="field" :class="{invalid:!!error}"><label :for="forId">{{label}}</label><slot/><small v-if="error" class="err" :id="forId+'-error'" role="alert">{{error}}</small></div></template>
