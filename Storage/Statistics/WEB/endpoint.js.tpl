export default function (input, ctx) {
  if (ctx.initData?.user?.id !== ${owner}) return null;
  const now = Date.now();
  if (now < ${opens} || now >= ${closes}) return null;
  return ${payload};
}
