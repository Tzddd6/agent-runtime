document.addEventListener('DOMContentLoaded', () => {
  const preset = document.getElementById('preset');
  const supported = ['dynamic', 'document', 'kernel', 'resources', 'agents', 'ipc', 'litecua', 'llm', 'team', 'engineering'];
  for (const option of preset.options) option.disabled = !supported.includes(option.value);
  preset.value = 'dynamic';
  preset.dispatchEvent(new Event('change'));
  const policy = document.getElementById('policy');
  if (policy) policy.disabled = true;
});
