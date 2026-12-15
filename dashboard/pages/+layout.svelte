<script>
	import '@evidence-dev/tailwind/fonts.css';
	import '../app.css';
	import { EvidenceDefaultLayout } from '@evidence-dev/core-components';
	import { base } from '$app/paths';
	import { page } from '$app/stores';
	import { Query } from '@evidence-dev/sdk/usql';
	import { onDestroy } from 'svelte';

	export let data;

	const navItems = [
		{ label: 'Overview', path: '/' },
		{ label: 'Routes', path: '/routes' },
		{ label: 'Segments', path: '/segments' },
		{ label: 'Coverage', path: '/coverage' }
	];

	function normalizePath(p) {
		const cleaned = (p || '/').replace(/\/+$/, '');
		return cleaned === '' ? '/' : cleaned;
	}

	function isActive(pathname, target) {
		return normalizePath(pathname) === normalizePath(`${base}${target}`);
	}

	let fetched = false;
	let dataThrough = null;
	let unsubscribe = null;

	$: if (data?.__db?.query && !fetched) {
		fetched = true;
		const manifestQuery = Query.create(
			"SELECT strftime(max_service_date, '%Y-%m-%d') AS max_date FROM mbta.manifest",
			data.__db.query,
			{ id: 'layout_manifest_freshness' }
		);
		unsubscribe = manifestQuery.subscribe((rows) => {
			if (rows?.[0]?.max_date) {
				dataThrough = rows[0].max_date;
			}
		});
		manifestQuery.fetch();
	}

	onDestroy(() => {
		if (unsubscribe) {
			unsubscribe();
		}
	});
</script>

<svelte:head>
	<link rel="preconnect" href="https://fonts.googleapis.com" />
	<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin="anonymous" />
	<link
		rel="stylesheet"
		href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap"
	/>
</svelte:head>

<div class="ops-shell">
	<header class="ops-header print:hidden">
		<div class="ops-header-inner">
			<a href={`${base}/`} class="ops-brand">
				<span class="ops-brand-title">MBTA Reliability Pipeline</span>
			</a>

			<nav class="ops-nav" aria-label="Primary navigation">
				{#each navItems as item}
					<a
						href={item.path === '/' ? `${base}/` : `${base}${item.path}/`}
						class="ops-nav-link"
						class:active={isActive($page.url.pathname, item.path)}
					>
						{item.label}
					</a>
				{/each}
			</nav>

			<div class="ops-freshness" title="Latest service date included in published marts">
				{#if dataThrough}
					Data through {dataThrough}
				{:else}
					Data through pending
				{/if}
			</div>
		</div>
	</header>

	<div class="ops-main">
		<EvidenceDefaultLayout
			{data}
			hideHeader={true}
			hideSidebar={true}
			hideBreadcrumbs={true}
			hideTOC={true}
			maxWidth="1280"
			builtWithEvidence={false}
			neverShowQueries={true}
		>
			<slot slot="content" />
		</EvidenceDefaultLayout>
	</div>

	<footer class="ops-footer">
		<div class="ops-footer-inner">
			<div>
				Data sourced under the MassDOT Developers License (<a
					href="https://performancedata.mbta.com"
					target="_blank"
					rel="noreferrer">performancedata.mbta.com</a
				>). All timestamps in America/New_York.
			</div>
			<div>Unofficial project, not affiliated with MassDOT or the MBTA.</div>
		</div>
	</footer>
</div>
