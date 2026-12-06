create or alter function ads.fn_fastest_waiting_list
(
    @benefit_key int
)
returns table
as
return
(
    select top (20)
        wl.*

    from ads.current_waiting_list as wl

    where wl.benefit_key = @benefit_key
        and wl.no_of_ppl_waiting is not null
        and wl.is_excluded_provider = 0

    order by
        wl.no_of_ppl_waiting asc,
        case
            when wl.avg_waiting_time is null then 1
            else 0
        end asc,
        wl.avg_waiting_time asc,
        wl.ads_row_id asc
);

--wywołanie:
--select *
--from ads.fn_fastest_waiting_list(15)
--order by
  --  no_of_ppl_waiting asc,
    --case
      --  when avg_waiting_time is null then 1
        --else 0
    --end asc,
    --avg_waiting_time asc,
    --ads_row_id asc;