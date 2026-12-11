function readRecoveryLink() {
  const tokenField = document.querySelector('input[name="token"]');
  if (tokenField && window.location.hash) {
    tokenField.value = window.location.hash.slice(1);
    history.replaceState(null, '', window.location.pathname);
  }
}
readRecoveryLink();
window.addEventListener('hashchange', readRecoveryLink);
